"""Shared exact-event and companion-layer execution for HTTP and MCP."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

from mapmover.api_query_shared import json_safe
from contracts.material_policy import query_result_citation
from mapmover.data_loading import load_catalog, load_source_metadata, source_material_record, pack_material_record
from mapmover.duckdb_helpers import parquet_available, path_to_uri, run_df
from mapmover.execution.event_execution import _build_single_event_message
from contracts.disaster_results import DISASTER_PACKS, annotate_disaster_rows as explain_disaster_rows, result_contract, supporting_columns
from contracts.metric_scope import DAMAGE_SCOPES, add_metric_scopes
from mapmover.logging_analytics import logger
from mapmover.paths import GLOBAL_DIR
from mapmover.queries.disaster_columns import (
    LINK_COLUMNS, EVENT_SUMMARY_COLUMNS, EVENT_GEOMETRY_COLUMNS,
    EXACT_EVENT_ROW_COLUMNS, EVENT_DETAIL_LIMIT, MAX_CHAIN_DEPTH,
)
from mapmover.queries.disaster_frames import load_hurricane_positions
from mapmover.queries.disaster_observations import (
    load_earthquake_aftershock_rows, load_tsunami_runup_rows,
    tsunami_runups_available, load_tornado_sequence_rows,
    load_wildfire_progression_matches, wildfire_frame_file,
)
from mapmover.queries.tables import select_rows
from mapmover.queries.disaster_paths import release_data
from mapmover.runtime.disaster_presentation import annotate_disaster_rows, annotate_hurricane_matches
from mapmover.runtime.event_catalog_search import (
    _classify_exact_event_identifier, _get_exact_event_candidates,
    _resolve_exact_event_parquet_for_candidate, _search_named_event_candidates,
)

LAT_FIELDS = ("lat", "latitude", "centroid_lat")
LON_FIELDS = ("lon", "longitude", "centroid_lon")


def _load_exact_event_metadata(candidate: dict) -> dict:
    metadata_source_id = str(candidate.get("metadata_source_id") or "").strip()
    if not metadata_source_id:
        return {}
    metadata = load_source_metadata(metadata_source_id)
    return metadata if isinstance(metadata, dict) else {}


def _find_first_present(row: dict, candidates: tuple[str, ...]):
    for field in candidates:
        value = row.get(field)
        if value is not None and not pd.isna(value):
            return value
    return None


def _parse_bbox_props(value) -> tuple[float, float, float, float] | None:
    if value is None or pd.isna(value):
        return None
    parsed = value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except Exception:
            return None
    if not isinstance(parsed, (list, tuple)) or len(parsed) != 4:
        return None
    try:
        min_lon, min_lat, max_lon, max_lat = [float(v) for v in parsed]
    except Exception:
        return None
    return min_lon, min_lat, max_lon, max_lat


def _parse_track_coords(value) -> list[list[float]] | None:
    if value is None or pd.isna(value):
        return None
    parsed = value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except Exception:
            return None
    if not isinstance(parsed, list) or len(parsed) < 2:
        return None
    coords: list[list[float]] = []
    for item in parsed:
        if not isinstance(item, (list, tuple)) or len(item) < 2:
            continue
        try:
            lon = float(item[0])
            lat = float(item[1])
        except Exception:
            continue
        coords.append([lon, lat])
    return coords if len(coords) >= 2 else None


def _build_exact_event_geometry(props: dict, event_type: str) -> dict | None:
    lat = _find_first_present(props, LAT_FIELDS)
    lon = _find_first_present(props, LON_FIELDS)
    if lat is not None and lon is not None:
        return {"type": "Point", "coordinates": [float(lon), float(lat)]}

    bbox = _parse_bbox_props(props.get("bbox"))
    if bbox is not None:
        min_lon, min_lat, max_lon, max_lat = bbox
        props.setdefault("bbox_min_lon", min_lon)
        props.setdefault("bbox_min_lat", min_lat)
        props.setdefault("bbox_max_lon", max_lon)
        props.setdefault("bbox_max_lat", max_lat)
        centroid_lon = (min_lon + max_lon) / 2.0
        centroid_lat = (min_lat + max_lat) / 2.0
        props.setdefault("centroid_lon", centroid_lon)
        props.setdefault("centroid_lat", centroid_lat)
        return {"type": "Point", "coordinates": [centroid_lon, centroid_lat]}

    if event_type == "hurricane":
        track_coords = _parse_track_coords(props.get("track_coords"))
        if track_coords:
            mid_index = max(0, len(track_coords) // 2)
            centroid_lon = float(track_coords[mid_index][0])
            centroid_lat = float(track_coords[mid_index][1])
            props.setdefault("centroid_lon", centroid_lon)
            props.setdefault("centroid_lat", centroid_lat)
            return {"type": "Point", "coordinates": [centroid_lon, centroid_lat]}

    return None


def _build_exact_event_feature(row: dict, event_type: str, source_id: str, pack_id: str, identifier_field: str, metadata: dict | None = None) -> dict | None:
    props = {}
    for key, value in row.items():
        if value is None or pd.isna(value):
            continue
        if hasattr(value, "item"):
            value = value.item()
        if isinstance(value, pd.Timestamp):
            value = value.isoformat()
        props[key] = value

    exact_value = str(props.get(identifier_field) or "").strip()
    if exact_value and "event_id" not in props:
        props["event_id"] = exact_value
    props["event_type"] = props.get("event_type") or event_type
    geometry = _build_exact_event_geometry(props, event_type)
    if geometry is None:
        return None
    metadata = metadata or {}
    source_name = str(metadata.get("source_name", source_id))
    source_url = str(metadata.get("source_url", ""))

    payload = {
        "type": "events",
        "data_type": "events",
        "source_id": source_id,
        "pack_id": pack_id,
        "event_type": event_type,
        "geojson": {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "geometry": geometry,
                    "properties": props,
                }
            ],
        },
        "count": 1,
        "summary": f"Showing {pack_id} event {props.get('event_id') or exact_value}",
        "sources": [{
            "id": source_id,
            "name": source_name,
            "url": source_url,
        }],
    }
    message = _build_single_event_message(event_type, props, query_text=f"show {event_type} event")
    if message:
        payload["message"] = message
    return payload


def _select_event_candidate_row(
    parquet_path: Path,
    identifier_field: str,
    identifier_value: str,
    *,
    columns: list[str],
    exact_only: bool = False,
) -> pd.DataFrame:
    """Select one event row with the same ID matching on both transports."""
    variants = [identifier_value]
    if not exact_only and isinstance(identifier_value, str):
        for variant in (identifier_value.lower(), identifier_value.upper()):
            if variant not in variants:
                variants.append(variant)
    for variant in variants:
        frame = select_rows(
            parquet_path,
            columns=columns,
            exact_filters={identifier_field: variant},
            limit=1,
        )
        if not frame.empty:
            return frame
    return pd.DataFrame()


def _query_exact_event(candidate: dict, identifier_field: str, identifier_value: str) -> pd.DataFrame:
    parquet_path, _metadata = _resolve_exact_event_parquet_for_candidate(candidate)
    columns = list(dict.fromkeys(EXACT_EVENT_ROW_COLUMNS + (identifier_field,)))
    return _select_event_candidate_row(
        parquet_path, identifier_field, identifier_value, columns=columns,
    )


def _query_exact_event_projected(
    candidate: dict,
    identifier_field: str,
    identifier_value: str,
    *,
    include_geometry: bool = False,
    include_estimates: bool = False,
    exact_only: bool = False,
) -> tuple[Path, pd.DataFrame]:
    """Resolve an event without loading shape fields unless requested."""
    from mapmover.mcp_execution import mark_mcp_stage, record_mcp_file

    mark_mcp_stage("event_exact_row")
    parquet_path, _metadata = _resolve_exact_event_parquet_for_candidate(candidate)
    record_mcp_file(parquet_path)
    columns = list(EVENT_SUMMARY_COLUMNS)
    columns.append("event_anchor_method")
    rules = result_contract(candidate.get("source_id"), _metadata or candidate)
    from contracts.disaster_estimates import estimate_columns
    for field in rules.get("estimates", {}):
        columns.extend(v for k, v in estimate_columns(field).items() if k != "estimates_json" or include_estimates)
    columns.extend(rules.get("value_state_columns", {}))
    columns.extend(rules.get("value_state_columns", {}).values())
    columns.extend(rules.get("measures", {}))
    columns.extend(rules["codes"])
    columns.extend(rules["evidence"])
    columns.extend(supporting_columns(rules, rules["evidence"]))
    columns.extend(DAMAGE_SCOPES.get(candidate.get("source_id"), {}))
    if identifier_field not in columns:
        columns.append(identifier_field)
    if include_geometry:
        columns.extend(EVENT_GEOMETRY_COLUMNS)
    frame = _select_event_candidate_row(
        parquet_path, identifier_field, identifier_value,
        columns=list(dict.fromkeys(columns)), exact_only=exact_only,
    )
    for native, public in (("source_lat", "latitude"), ("source_lon", "longitude"),
                           ("source_end_lat", "end_latitude"), ("source_end_lon", "end_longitude")):
        if native in frame:
            values = frame.pop(native)
            frame[public] = frame[public].fillna(values) if public in frame else values
    frame.attrs["disaster_results"] = rules
    return parquet_path, frame


class EventRequestError(ValueError):
    """A public validation message safe to return to clients."""


def _resolve_event_record(
    identifier_value: str,
    *,
    pack_id: str | None = None,
    source_id: str | None = None,
    include_geometry: bool = False,
    include_estimates: bool = False,
) -> tuple[dict, dict] | None:
    from mapmover.mcp_execution import mark_mcp_stage

    mark_mcp_stage("event_candidate_catalog")
    normalized_identifier = str(identifier_value or "").strip()
    if not normalized_identifier:
        return None
    candidates = _get_exact_event_candidates(
        str(pack_id).strip().lower() if pack_id else None,
        identifier_value=normalized_identifier,
    )
    if source_id is not None:
        normalized_source_id = str(source_id).strip()
        if not pack_id or not normalized_source_id:
            raise EventRequestError("Exact event lookup requires both pack_id and source_id.")
        candidates = [candidate for candidate in candidates if candidate["source_id"] == normalized_source_id]
        if len(candidates) != 1:
            raise EventRequestError(f"Event source '{normalized_source_id}' is not published in pack '{pack_id}'.")
        candidate = candidates[0]
        event_path, df = _query_exact_event_projected(
            candidate, "event_id", normalized_identifier,
            include_geometry=include_geometry, include_estimates=include_estimates, exact_only=True,
        )
        if df.empty:
            return None
        row = {
            str(key): json_safe(value)
            for key, value in df.iloc[0].to_dict().items()
            if json_safe(value) is not None
        }
        row.setdefault("event_id", normalized_identifier)
        return dict(candidate, parquet_path=event_path, projected_fields=tuple(df.columns),
                    disaster_results=df.attrs.get("disaster_results")), row
    if not pack_id:
        hinted_packs, strict_hint = _classify_exact_event_identifier(normalized_identifier)
        if hinted_packs:
            hinted = set(hinted_packs)
            candidates = sorted(candidates, key=lambda entry: 0 if entry["pack_id"] in hinted else 1)
            if strict_hint:
                candidates = [entry for entry in candidates if entry["pack_id"] in hinted]

    failed_sources: set[str] = set()
    for candidate in candidates:
        for identifier_field in candidate.get("id_fields") or ("event_id",):
            try:
                event_path, df = _query_exact_event_projected(
                    candidate,
                    identifier_field,
                    normalized_identifier,
                    include_geometry=include_geometry, include_estimates=include_estimates,
                )
            except Exception as exc:
                failed_sources.add(str(candidate.get("source_id") or "unknown"))
                logger.warning(
                    "Projected event lookup failed for %s.%s=%s: %s",
                    candidate.get("source_id"), identifier_field, normalized_identifier, exc,
                )
                continue
            if df.empty:
                continue
            row = {
                str(key): json_safe(value)
                for key, value in df.iloc[0].to_dict().items()
                if json_safe(value) is not None
            }
            exact_value = str(row.get(identifier_field) or normalized_identifier).strip()
            row.setdefault("event_id", exact_value)
            return dict(candidate, parquet_path=event_path, projected_fields=tuple(df.columns),
                        disaster_results=df.attrs.get("disaster_results")), row
    if failed_sources:
        raise RuntimeError(
            "Event lookup could not complete for source(s): "
            + ", ".join(sorted(failed_sources))
        )
    return None


def selected_disaster_links_path() -> Path | None:
    catalog = load_catalog() or {}
    graph = catalog.get('disaster_links') or {}
    sha256 = str(graph.get('sha256') or '')
    relative = f'disasters/link_builds/{sha256}/links.parquet'
    if not re.fullmatch(r'[a-f0-9]{64}', sha256) or graph.get('path') != f'global/{relative}':
        return None
    active = {row['pack_id']: row.get('build_id') for row in catalog.get('packs', [])}
    if not graph.get('pack_builds') or any(active.get(pack) != build for pack, build in graph['pack_builds'].items()):
        return None
    return GLOBAL_DIR / relative


def _event_relationship_rows(event_id: str, *, depth: int, limit: int) -> dict:
    """Traverse the event graph by event IDs, never by shared geography loc_ids."""
    selected_path = selected_disaster_links_path()
    links_path = selected_path or GLOBAL_DIR / "disasters/links.parquet"
    columns = LINK_COLUMNS + ['derivation_method']
    if selected_path:
        columns += [f"{side}_{field}" for side in ("parent", "child") for field in ("event_type", "source_id")]
    catalog_sources = {
        row["source_id"]: row["pack_id"] for row in (load_catalog() or {}).get("sources", [])
        if row.get("source_id") and row.get("pack_id")
    } if selected_path else {}
    if not parquet_available(links_path):
        return {"depth": depth, "links": [], "count": 0, "truncated": False}

    effective_depth = max(1, min(int(depth or 1), MAX_CHAIN_DEPTH))
    effective_limit = max(1, min(int(limit or 100), EVENT_DETAIL_LIMIT))
    queue: list[tuple[str, int]] = [(event_id, 0)]
    visited: set[str] = set()
    seen_edges: set[tuple[str, str, str]] = set()
    links: list[dict] = []

    while queue and len(links) < effective_limit:
        current_event_id, current_depth = queue.pop(0)
        if current_event_id in visited:
            continue
        visited.add(current_event_id)
        if current_depth >= effective_depth:
            continue
        parents = select_rows(
            links_path,
            columns=columns,
            exact_filters={"parent_event_id": current_event_id},
            limit=effective_limit,
        )
        children = select_rows(
            links_path,
            columns=columns,
            exact_filters={"child_event_id": current_event_id},
            limit=effective_limit,
        )
        directed = [(parents, "outgoing"), (children, "incoming")]
        for frame, direction in directed:
            for _, raw in frame.iterrows():
                parent = str(raw.get("parent_event_id") or "").strip()
                child = str(raw.get("child_event_id") or "").strip()
                link_type = str(raw.get("link_type") or "linked").strip()
                if not parent or not child:
                    continue
                edge_key = (parent, child, link_type)
                if edge_key in seen_edges:
                    continue
                seen_edges.add(edge_key)
                related_event_id = child if direction == "outgoing" else parent
                side = 'child' if direction == 'outgoing' else 'parent'
                link = {
                    "parent_event_id": parent,
                    "child_event_id": child,
                    "related_event_id": related_event_id,
                    "related_event_type": json_safe(raw.get(f'{side}_event_type')) or _extract_event_type(related_event_id),
                    "related_loc_id": json_safe(raw.get(f'{side}_loc_id')),
                    "direction": direction,
                    "relationship": link_type,
                    "source": json_safe(raw.get("source")),
                    "method": json_safe(raw.get("derivation_method")),
                    "confidence": json_safe(raw.get("confidence")),
                    "depth": current_depth + 1,
                }
                source_id = json_safe(raw.get(f"{side}_source_id"))
                pack_id = catalog_sources.get(source_id)
                if pack_id:
                    link["next_call"] = {
                        "tool": "get_event",
                        "arguments": {"pack_id": pack_id, "source_id": source_id, "event_id": related_event_id,
                                      "include": ["relationships"]},
                    }
                links.append(link)
                if len(links) >= effective_limit:
                    break
                if related_event_id not in visited:
                    queue.append((related_event_id, current_depth + 1))
            if len(links) >= effective_limit:
                break
    return {
        "depth": effective_depth,
        "links": links,
        "count": len(links),
        "truncated": bool(queue) or len(links) >= effective_limit,
    }


def _event_affected_places(candidate: dict, event_id: str, *, limit: int, offset: int = 0,
                           country: str | None = None) -> dict:
    from .geography_reference import load_iso_codes
    names = load_iso_codes().get("iso3_to_name") or {}
    if country is not None:
        if not isinstance(country, str) or not re.fullmatch("[A-Za-z]{3}", country):
            raise EventRequestError("affected_country requires an ISO3 code")
        country = country.upper()
        if country not in names:
            raise EventRequestError("Unknown affected_country. Choose an ISO3 code from country_summary.")
    pack_id = str(candidate.get("pack_id") or "").strip().lower()
    source_id = str(candidate.get("source_id") or "").strip().lower()
    event_area_name = pack_id
    if pack_id == "wildfires" and source_id == "wildfires_usa":
        event_area_name = "wildfires_usa"
    elif pack_id == "wildfires" and source_id == "can_wildfires":
        event_area_name = "wildfires_can"
    candidate_paths = [GLOBAL_DIR / f"disasters/event_areas/{event_area_name}.parquet"]
    try:
        event_path, _ = _resolve_exact_event_parquet_for_candidate(candidate)
        source_local_path = event_path.parent / "event_areas.parquet"
        from mapmover.api_query_runtime import release_affected_area_path

        release_path = release_affected_area_path(event_path, pack_id)
        selected_paths = [source_local_path]
        if release_path is not None:
            selected_paths.append(release_path)
        if release_path is not None:
            candidate_paths = selected_paths
        else:
            candidate_paths = list(dict.fromkeys([*selected_paths, *candidate_paths]))
    except Exception:
        pass
    effective_limit = max(1, min(int(limit or 100), EVENT_DETAIL_LIMIT))
    rows = pd.DataFrame()
    available = False
    columns = ("affected_loc_id", "impact_type", "area_km2", "pct_affected", "distance_km",
               "target_family", "target_level", "area_binding_method", "region_source",
               "qualifying_cells", "minimum_cell_cdi", "minimum_cell_responses",
               "estimated_radius_km", "source_radius_position_count", "runup_observation_count",
               "radius_km", "model_basis", "source_county_reference_rows")
    summary = []
    other_scopes = []
    for path in candidate_paths:
        if not parquet_available(path):
            continue
        try:
            rows = select_rows(
                path,
                columns=columns,
                exact_filters={"event_id": event_id},
                loc_id_scope_filters={"affected_loc_id": country} if country else None,
                order_by=columns,
                limit=effective_limit + 1,
                offset=offset,
            )
        except duckdb.HTTPException as error:
            # Cloud parquet availability allows a remote probe. An absent
            # optional source companion must leave the release fallback usable.
            if getattr(error, "status_code", None) == 404 or "(HTTP 404 Not Found)" in str(error):
                continue
            raise
        available = True
        if rows.empty and not (offset or country):
            continue
        # Count the selected companion before paging. Never replace a selected
        # event with legacy rows just because its country page is empty.
        counts = run_df("""
            SELECT split_part(affected_loc_id, '-', 1) AS scope_id, count(*) AS records,
                   count(DISTINCT affected_loc_id) AS places,
                   count(*) FILTER (WHERE strpos(affected_loc_id, '-') = 0) AS country_level_records
            FROM read_parquet(?) WHERE event_id = ?
            GROUP BY 1 ORDER BY 1
        """, [path_to_uri(path), event_id])
        if not counts.empty:
            for item in counts.to_dict("records"):
                scope = item.pop("scope_id")
                if scope in names:
                    summary.append({"iso3": scope, "country_name": names[scope], **item})
                else:
                    item.pop("country_level_records")
                    other_scopes.append({"scope_id": scope, **item})
            break
    if not available:
        return {"places": [], "count": 0, "truncated": False, "available": False,
                "offset": offset, "next_offset": None}
    truncated = len(rows) > effective_limit
    places = []
    for _, row in rows.head(effective_limit).iterrows():
        places.append({
            str(key): json_safe(value)
            for key, value in row.to_dict().items()
            if key != "event_id" and json_safe(value) is not None
        })
    annotate_disaster_rows(places, affected=True)
    return {"places": places, "count": len(places), "truncated": truncated, "available": True,
            "country_summary": summary, "affected_country": country,
            "other_scope_summary": other_scopes,
            "page_scope": "Sorted by affected ID, not severity. Whole-event counts reflect recorded links. "
                          "Country-level records identify only a country or territory and do not imply nationwide impact.",
            "offset": offset, "next_offset": offset + len(places) if truncated else None}


def _event_observations(candidate: dict, row: dict, *, limit: int) -> dict:
    pack_id = str(candidate.get("pack_id") or "").strip().lower()
    event_id = str(row.get("event_id") or "").strip()
    effective_limit = max(1, min(int(limit or 100), EVENT_DETAIL_LIMIT))
    event_path, _ = _resolve_exact_event_parquet_for_candidate(candidate)
    base = release_data(event_path, pack_id)
    source = candidate.get("source_id")
    empty = {"kind": "none", "rows": [], "count": 0, "truncated": False, "available": False}
    if pack_id == "hurricanes":
        if base and source != "hurricanes":
            return empty
        storm_id = str(row.get("storm_id") or event_id)
        rows = load_hurricane_positions(storm_id, event_path=event_path, limit=effective_limit + 1)
        return {"kind": "track_positions", "rows": rows[:effective_limit],
                "count": min(len(rows), effective_limit), "truncated": len(rows) > effective_limit,
                "available": bool(rows)}
    if base and pack_id == "earthquakes":
        # This release has no admitted mainshock/aftershock relation.
        return dict(empty, kind="aftershocks")
    if base and pack_id in ("tornadoes", "floods"):
        if pack_id == "tornadoes" and source == "tornadoes":
            frame = select_rows(base / "sources/spc_physical_tornado/source_segments.parquet",
                columns=["event_id", "source_all_row_number", "source_physical_event_id",
                         "source_state", "source_date", "source_time", "source_ns", "source_sn",
                         "source_sg", "mapping_status"],
                exact_filters={"event_id": event_id}, order_by="source_all_row_number",
                limit=effective_limit + 1)
            kind = "track_source_rows"
            note = "SPC source rows may include a whole-track row and state segments. Do not add their losses."
        elif source == "noaa_storm_events_floods" and row.get("episode_id") is not None:
            frame = select_rows(event_path,
                columns=["event_id", "episode_id", "event_type", "timestamp", "year",
                         "time_precision", "loc_id", "source_state", "source_county_name"],
                exact_filters={"episode_id": row["episode_id"]}, order_by=("timestamp", "event_id"),
                limit=effective_limit + 1)
            kind = "episode_members"
            note = "NOAA flood reports sharing the episode ID. Each report has its own location and impact scope."
        else:
            return empty
        rows = [json_safe(record) for record in frame.head(effective_limit).to_dict(orient="records")]
        return dict(kind=kind, rows=rows, count=len(rows), available=bool(rows),
                    truncated=len(frame)>effective_limit, measurement_note=note)
    elif pack_id == "tsunamis":
        try:
            if not tsunami_runups_available(event_path=event_path):
                raise FileNotFoundError("Missing observation table")
            frame = load_tsunami_runup_rows(event_id, limit=effective_limit + 1, event_path=event_path)
        except Exception:
            logger.exception("Could not read tsunami observations")
            return {"kind": "runups", "available": False, "rows": [], "count": None,
                    "error": {"code": "observations_unavailable",
                              "message": "Observation data could not be read. Retry later. The event record is still available."}}
        truncated = len(frame) > effective_limit
        rows = [
            {str(key): json_safe(value) for key, value in item.items()
             if json_safe(value) is not None}
            for item in frame.head(effective_limit).to_dict(orient="records")
        ]
        return {"kind": "runups", "rows": rows, "count": len(rows),
                "truncated": truncated, "available": True,
                "measurement_note": "NOAA water observations include different measurement methods. "
                                    "Heights need not represent onshore run-up. Timestamp refers to the source event."}
    elif pack_id == "earthquakes":
        loaded = load_earthquake_aftershock_rows(event_id, limit=effective_limit + 1)
        if loaded is None:
            return {"kind": "aftershocks", "rows": [], "count": 0,
                    "truncated": False, "available": False}
        _, frame = loaded
        truncated = len(frame) > effective_limit
        rows = [
            {str(key): json_safe(value) for key, value in item.items()
             if json_safe(value) is not None}
            for item in frame.head(effective_limit).to_dict(orient="records")
        ]
        return {"kind": "aftershocks", "rows": rows, "count": len(rows),
                "truncated": truncated, "available": True}
    elif pack_id == "wildfires":
        year = row.get("year")
        matches = load_wildfire_progression_matches(event_id, event_path=event_path, resolved_year=int(year) if year is not None else None, include_perimeter=False, limit=effective_limit + 1)
        if not matches:
            return {"kind": "progression_frames", "rows": [], "count": 0,
                    "truncated": False, "available": False}
        _, frame = matches[0]
        truncated = len(frame) > effective_limit
        rows = [
            {str(key): json_safe(value) for key, value in item.items()
             if json_safe(value) is not None}
            for item in frame.head(effective_limit).to_dict(orient="records")
        ]
        return {"kind": "progression_frames", "rows": rows, "count": len(rows),
                "truncated": truncated, "available": True}
    elif pack_id == "tornadoes":
        loaded = load_tornado_sequence_rows(event_id)
        if loaded is None:
            return {"kind": "event_sequence", "rows": [], "count": 0,
                    "truncated": False, "available": False}
        _, _, frame = loaded
        truncated = len(frame) > effective_limit
        rows = [
            {str(key): json_safe(value) for key, value in item.items()
             if json_safe(value) is not None}
            for item in frame.head(effective_limit).to_dict(orient="records")
        ]
        return {"kind": "event_sequence", "rows": rows, "count": len(rows),
                "truncated": truncated, "available": True}

    return {"kind": "none", "rows": [], "count": 0, "truncated": False, "available": False}


def _parse_event_geometry(value):
    if value is None:
        return None
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except Exception:
            return None
    return value if isinstance(value, dict) and value.get("type") else None


def _track_geometry(coords):
    """Split dateline crossings so short track legs do not draw across the world."""
    parts = [[coords[0]]]
    for (x0, y0), (x1, y1) in zip(coords, coords[1:]):
        if abs(x1 - x0) > 180:
            edge = 180 if x0 > 0 else -180
            dx = x1 - x0 + 2 * edge
            lat = y0 if dx == 0 else y0 + (y1 - y0) * (edge - x0) / dx
            if x0 != edge:
                parts[-1].append([edge, lat])
            parts.append([[-edge, lat]])
        if parts[-1][-1] != [x1, y1]:
            parts[-1].append([x1, y1])
    lines = [p for p in parts if len(p) > 1]
    if not lines:
        return {"type": "Point", "coordinates": coords[0]}
    if len(lines) == 1:
        return {"type": "LineString", "coordinates": lines[0]}
    return {"type": "MultiLineString", "coordinates": lines}


def _event_geometry(candidate: dict, row: dict, *, mode: str, limit: int, observations=None, footprint_basis=None) -> dict:
    pack_id = str(candidate.get("pack_id") or "").strip().lower()
    event_id = str(row.get("event_id") or "").strip()
    if mode in ("footprint_summary", "footprint"):
        from mapmover.queries.disaster_footprints import footprint, map_directory, runup_points
        if pack_id == "tsunamis":
            points = runup_points(observations or _event_observations(candidate, row, limit=limit))
            if mode == "footprint_summary" and points["kind"] != "none":
                points.update(kind="runup_summary", geometry=None)
            return points
        event_path, _ = _resolve_exact_event_parquet_for_candidate(candidate)
        return footprint(map_directory(event_path, pack_id), event_id, max(1, min(limit, EVENT_DETAIL_LIMIT)),
                         summary=mode == "footprint_summary", basis=footprint_basis)
    if pack_id == "hurricanes":
        positions = observations or _event_observations(candidate, row, limit=limit)
        coords = [
            [item["longitude"], item["latitude"]]
            for item in positions.get("rows", [])
            if item.get("longitude") is not None and item.get("latitude") is not None
        ]
        if coords:
            return {"kind": "track", "geometry": _track_geometry(coords),
                    "observation_count": len(coords), "truncated": positions.get("truncated", False)}
    if pack_id == "tornadoes":
        coords = []
        for lon_key, lat_key in (("longitude", "latitude"), ("end_longitude", "end_latitude")):
            if row.get(lon_key) is not None and row.get(lat_key) is not None:
                coords.append([float(row[lon_key]), float(row[lat_key])])
        if len(coords) == 2 and coords[0] != coords[1]:
            return {"kind": "path", "geometry": {"type": "LineString", "coordinates": coords},
                    "basis": "Straight line between reported endpoints."}
    progression_path: Path | None = None
    if pack_id == "wildfires":
        year = row.get("year")
        if year is None:
            match = re.search(r"(?:^|-)((?:19|20)\d{2})(?:-|$)", event_id)
            year = int(match.group(1)) if match else None
        event_path, _ = _resolve_exact_event_parquet_for_candidate(candidate)
        packaged, progression_path = wildfire_frame_file(event_path, event_id)
        if not packaged and year is not None:
            progression_path = GLOBAL_DIR / f"disasters/wildfires/fire_progression_{int(year)}.parquet"
    if pack_id == "wildfires" and mode == "timeline":
        if progression_path is not None and parquet_available(progression_path):
            effective_limit = max(1, min(int(limit or 100), EVENT_DETAIL_LIMIT))
            matches = load_wildfire_progression_matches(event_id, event_path=event_path, resolved_year=int(year) if year is not None else None, limit=effective_limit + 1)
            frames = matches[0][1] if matches else pd.DataFrame()
            features = []
            for item in frames.head(effective_limit).to_dict(orient="records"):
                geometry = _parse_event_geometry(item.pop("perimeter", None))
                if geometry:
                    features.append({"type": "Feature", "geometry": geometry, "properties": {key: json_safe(value) for key, value in item.items() if key != "event_id"}})
            return {"kind": "progression", "features": features, "count": len(features), "truncated": len(frames) > effective_limit}
    geometry = _parse_event_geometry(row.get("perimeter"))
    if geometry:
        return {"kind": "perimeter", "geometry": geometry}
    if pack_id == "wildfires" and progression_path is not None and parquet_available(progression_path):
        # Find the actual last frame using metadata-only columns first.  Do not
        # mistake the last row inside a response limit for the event's current
        # perimeter, and do not read every historical polygon to find it.
        frame_index = select_rows(
            progression_path,
            columns=["event_id", "frame_id", "frame_part_id", "date", "day_num", "area_km2"],
            exact_filters={"event_id": event_id},
        )
        if not frame_index.empty:
            sort_columns = [column for column in ("date", "day_num", "frame_id") if column in frame_index.columns]
            if sort_columns:
                frame_index = frame_index.sort_values(sort_columns, ascending=True, na_position="first")
            latest = frame_index.iloc[-1]
            latest_frame_id = latest.get("frame_id")
            frame_filters = {"event_id": event_id}
            if latest_frame_id is not None and not pd.isna(latest_frame_id):
                frame_filters["frame_id"] = latest_frame_id
            elif packaged:
                frame_filters["day_num"] = int(latest["day_num"])
            perimeter = "derived_frame_polygon_geojson" if packaged else "perimeter"
            frame_rows = select_rows(
                progression_path,
                columns=["event_id", "frame_id", "frame_part_id", "date", "day_num", "area_km2", perimeter],
                exact_filters=frame_filters,
                limit=EVENT_DETAIL_LIMIT,
            )
            features = []
            for item in frame_rows.to_dict(orient="records"):
                frame_geometry = _parse_event_geometry(item.pop(perimeter, None))
                if frame_geometry:
                    features.append({
                        "type": "Feature",
                        "geometry": frame_geometry,
                        "properties": {
                            key: json_safe(value)
                            for key, value in item.items()
                            if key != "event_id" and json_safe(value) is not None
                        },
                    })
            if features:
                representative = features[0]["geometry"] if len(features) == 1 else {
                    "type": "FeatureCollection",
                    "features": features,
                }
                return {
                    "kind": "perimeter",
                    "geometry": representative,
                    "frame": features[0]["properties"],
                    "part_count": len(features),
                }
    if row.get("longitude") is not None and row.get("latitude") is not None:
        return {"kind": "point", "geometry": {"type": "Point", "coordinates": [float(row["longitude"]), float(row["latitude"])]}}
    return {"kind": "none", "geometry": None}


def _add_noaa_record_links(row: dict, pack_id: str) -> None:
    """Expose a stable JSON URL alongside each verified HazEL record identity."""
    api = "https://www.ngdc.noaa.gov/hazel/hazard-service/api/v1"
    event_id = str(row.get("event_id") or "")
    prefixes = {
        "earthquakes": ("noaa_significant", "earthquakes"),
        "tsunamis": ("noaa_ncei_hazel", "tsunamis/events"),
        "volcanoes": ("noaa_volcanic_impact_episodes", "volcanoes"),
    }
    if pack_id in prefixes:
        prefix, collection = prefixes[pack_id]
        native_id = event_id.removeprefix(prefix + ":") if event_id.startswith(prefix + ":") else ""
        if pack_id == "earthquakes" and not native_id:
            native_id = str(row.get("noaa_significant_match_id") or "")
        if re.fullmatch(r"[0-9]+", native_id):
            row["source_event_json_url"] = f"{api}/{collection}/{native_id}"
    if pack_id == "tsunamis":
        generator_id = str(row.get("source_earthquake_event_id") or "")
        if re.fullmatch(r"[0-9]+", generator_id):
            row["generator_earthquake_source_json_url"] = f"{api}/earthquakes/{generator_id}"
            row.setdefault("generator_earthquake_match_status",
                           "matched" if row.get("generator_earthquake_event_id") else "noaa_only")


def get_event_payload(
    event_id: str,
    *,
    pack_id: str | None = None,
    source_id: str | None = None,
    include: list[str] | None = None,
    relationship_depth: int = 1,
    geometry_mode: str = "current",
    footprint_basis: str | None = None,
    limit: int = 100,
    affected_places_offset: int = 0,
    affected_country: str | None = None,
) -> dict | None:
    """Return one event plus explicitly requested companion layers."""
    from mapmover.mcp_execution import mark_mcp_stage

    requested = {str(value or "").strip().lower() for value in (include or []) if str(value or "").strip()}
    resolved = _resolve_event_record(
        event_id,
        pack_id=pack_id,
        source_id=source_id,
        include_estimates="estimates" in requested,
        include_geometry="geometry" in requested and geometry_mode not in ("footprint_summary", "footprint"),
    )
    if resolved is None:
        return None
    candidate, row = resolved
    resolved_pack_id = str(candidate.get("pack_id") or "").strip().lower()
    canonical_event_id = str(row.get("event_id") or event_id).strip()
    _add_noaa_record_links(row, resolved_pack_id)
    geometry_fields = {key: row.pop(key) for key in EVENT_GEOMETRY_COLUMNS if key in row}
    geometry_row = {**row, **geometry_fields}
    # Keep companion reads on the exact release that supplied the event.
    event_path = candidate.get("parquet_path")
    packaged = bool(event_path) and release_data(event_path, resolved_pack_id) is not None
    source = candidate.get("source_id")
    if packaged:
        has_observations = (
            source in ("hurricanes", "tornadoes", "tsunamis_events")
            or (source == "noaa_storm_events_floods" and row.get("episode_id") is not None)
            or (resolved_pack_id == "wildfires" and wildfire_frame_file(event_path, canonical_event_id)[1] is not None)
        )
    else:
        has_observations = resolved_pack_id in {"earthquakes", "hurricanes", "tornadoes", "tsunamis", "wildfires"}
    has_point = row.get("latitude") is not None and row.get("longitude") is not None
    payload = {
        "event": row,
        "event_id": canonical_event_id,
        "pack_id": resolved_pack_id,
        "source_id": candidate.get("source_id"),
        "event_type": candidate.get("event_type"),
        "schema_class": (
            "event_track" if resolved_pack_id == "hurricanes" and has_observations
            else "event_polygon_progression" if resolved_pack_id == "wildfires"
            else "event_point"
        ),
        "available": {
            "relationships": True,
            "affected_places": resolved_pack_id in DISASTER_PACKS,
            "observations": has_observations,
            "geometry": not packaged or has_point or (has_observations and resolved_pack_id in {"hurricanes", "wildfires"}),
        },
        "included": sorted(requested),
    }
    if resolved_pack_id == "floods" and source == "floods":
        from contracts.metric_availability import DFO_EVENT_IMPACT_SCOPE, is_dfo_v090
        if is_dfo_v090(_load_exact_event_metadata(candidate)) or canonical_event_id.lower().startswith("dfo-"):
            row.setdefault("impact_scope", "single_flood_event")
            payload["impact_scope_note"] = DFO_EVENT_IMPACT_SCOPE
    estimate_fields = (candidate.get("disaster_results") or {}).get("estimates", {})
    if estimate_fields or "estimates" in requested:
        payload["available"]["estimates"] = bool(estimate_fields)
    if "estimates" in requested:
        payload["estimates"] = {}
        for field in estimate_fields:
            raw = row.pop(field + "_estimates_json", None)
            if raw:
                payload["estimates"][field] = json.loads(raw)
    if row.get("time_precision") in ("year", "month", "day") and row.get("timestamp"):
        payload["time_note"] = ("Timestamp is a sorting anchor. Use the reported year and time precision. "
                                "BCE timestamps use astronomical year numbering.")
    if payload["schema_class"] == "event_track" and row.get("timestamp"):
        payload["time_note"] = "Track start in UTC. The representative location may occur later. See observations for positions and times."
    source_record = source_material_record(candidate.get("metadata_source_id") or candidate["source_id"])
    citation = query_result_citation(
        source_record,
        pack_material_record(resolved_pack_id),
        accessed=datetime.now(timezone.utc).date().isoformat(),
    )
    if citation:
        payload["citation"] = citation
    add_metric_scopes(payload, candidate.get("source_id"), row, candidate)
    annotate_disaster_rows([row])
    if resolved_pack_id in DISASTER_PACKS or (candidate.get("disaster_results") or {}).get("measures"):
        notices = []
        explain_disaster_rows(candidate.get("source_id") or "", [row], notices, metadata=candidate,
                              metrics=tuple(f for f in candidate.get("projected_fields", ()) if not f.endswith("_estimates_json")))
        if notices:
            payload.setdefault("warnings", []).extend(notices)
    if resolved_pack_id == "hurricanes":
        annotate_hurricane_matches(payload)
    if "relationships" in requested:
        payload["relationship_note"] = ("Links cover recorded associations only. Missing links do not rule out related events. "
                                        "Search companion sources independently. Do not transfer or add tolls across linked hazards.")
        mark_mcp_stage("event_relationships")
        payload["relationships"] = _event_relationship_rows(
            canonical_event_id, depth=relationship_depth, limit=limit,
        )
    if "affected_places" in requested:
        mark_mcp_stage("event_affected_places")
        payload["affected_places"] = _event_affected_places(
            candidate, canonical_event_id, limit=limit, offset=affected_places_offset, country=affected_country,
        )
    if "observations" in requested:
        mark_mcp_stage("event_observations")
        payload["observations"] = _event_observations(candidate, row, limit=limit)
        if "available" in payload["observations"]:
            payload["available"]["observations"] = payload["observations"]["available"]
    if "geometry" in requested:
        mark_mcp_stage("event_geometry")
        payload["geometry"] = _event_geometry(
            candidate, geometry_row, mode=geometry_mode, limit=limit, observations=payload.get("observations"),
            footprint_basis=footprint_basis,
        )
    if "affected_places" in requested:
        payload["available"]["affected_places"] = payload["affected_places"]["available"]
    if "geometry" in requested:
        layer = payload["geometry"]
        if geometry_mode in ("footprint", "footprint_summary"):
            payload["available"]["footprint"] = layer["kind"] != "none"
            payload["available"]["geometry"] |= payload["available"]["footprint"]
        else:
            payload["available"]["geometry"] = layer["kind"] != "none"
        if layer["kind"] == "footprint_summary":
            layer["map_hint"] = ("To map one layer, repeat this event request with include=['geometry'], "
                                 "geometry_mode=footprint and footprint_basis copied from layers[].basis.")
        elif layer["kind"] == "runup_summary":
            layer["map_hint"] = "Use geometry_mode=footprint with include=['geometry'] for runup points. Omit footprint_basis."
        elif layer["kind"] == "none" and geometry_mode in ("footprint", "footprint_summary"):
            layer["map_hint"] = ("Check geometry_mode=footprint_summary for an available basis." if footprint_basis else
                                 "No footprint available for this selection. Try current for a representative location.")
    payload["next_steps"] = {
        key: {
            "tool": "get_event",
            "arguments": {"event_id": canonical_event_id, "pack_id": resolved_pack_id, "source_id": candidate.get("source_id"), "include": [key]},
        }
        for key, available in payload["available"].items()
        if available and key not in requested and key != "footprint"
    }
    return payload




def _resolve_exact_event_payload(identifier_value: str, pack_id: str | None = None) -> dict | None:
    normalized_identifier = str(identifier_value or "").strip()
    if not normalized_identifier:
        return None

    if pack_id:
        normalized_pack = str(pack_id).strip().lower()
        candidates = _get_exact_event_candidates(normalized_pack, identifier_value=normalized_identifier)
    else:
        candidates = _get_exact_event_candidates(identifier_value=normalized_identifier)
        hinted_packs, strict_hint = _classify_exact_event_identifier(normalized_identifier)
        if hinted_packs:
            hinted_set = set(hinted_packs)
            if strict_hint:
                candidates = [entry for entry in candidates if entry["pack_id"] in hinted_set]
            else:
                candidates = sorted(
                    candidates,
                    key=lambda entry: (0 if entry["pack_id"] in hinted_set else 1, hinted_packs.index(entry["pack_id"]) if entry["pack_id"] in hinted_set else 999)
                )

    for candidate in candidates:
        source_id = candidate["source_id"]
        event_type = candidate["event_type"]
        metadata = _load_exact_event_metadata(candidate)
        for identifier_field in candidate["id_fields"]:
            try:
                df = _query_exact_event(candidate, identifier_field, normalized_identifier)
            except Exception as exc:
                logger.warning("Exact event lookup failed for %s.%s=%s: %s", source_id, identifier_field, normalized_identifier, exc)
                continue
            if df.empty:
                continue
            row = df.head(1).iloc[0].to_dict()
            payload = _build_exact_event_feature(
                row,
                event_type=event_type,
                source_id=source_id,
                pack_id=candidate["pack_id"],
                identifier_field=identifier_field,
                metadata=metadata,
            )
            if payload:
                return payload
    named_candidates = _search_named_event_candidates(
        normalized_identifier,
        pack_id=pack_id,
        limit=5,
    )
    if len(named_candidates) == 1:
        matched_event_id = str(named_candidates[0].get("event_id") or "").strip()
        matched_pack_id = str(named_candidates[0].get("pack_id") or "").strip().lower() or None
        if matched_event_id:
            return _resolve_exact_event_payload(matched_event_id, pack_id=matched_pack_id)

    # Earthquake exact ids are a critical live/ops path. Keep a direct fallback
    # to the earthquake loader so exact-event lookup still works even if the
    # generic candidate resolution misses a cloud/runtime edge case.
    normalized_pack = str(pack_id or "").strip().lower()
    if normalized_pack == "earthquakes":
        try:
            df = _load_earthquake_exact_event_row(normalized_identifier)
        except Exception as exc:
            logger.warning(
                "Earthquake exact fallback failed for %s: %s",
                normalized_identifier,
                exc,
            )
        else:
            if not df.empty:
                metadata = load_source_metadata("earthquakes_events") or {}
                row = df.head(1).iloc[0].to_dict()
                payload = _build_exact_event_feature(
                    row,
                    event_type="earthquake",
                    source_id="earthquakes_events",
                    pack_id="earthquakes",
                    identifier_field="event_id",
                    metadata=metadata,
                )
                if payload:
                    return payload
    return None


def _load_earthquake_exact_event_row(event_id: str) -> pd.DataFrame:
    events_path = GLOBAL_DIR / "disasters/earthquakes/events.parquet"
    if not parquet_available(events_path):
        return pd.DataFrame()
    return select_rows(events_path, columns=EXACT_EVENT_ROW_COLUMNS, exact_filters={"event_id": event_id}, limit=1)



def _extract_event_type(loc_id: str) -> str:
    type_map = {
        "EQ": "earthquake",
        "TSUN": "tsunami",
        "VOLC": "volcano",
        "HRCN": "hurricane",
        "TORN": "tornado",
        "FIRE": "wildfire",
        "FLOOD": "flood",
        "LAND": "landslide",
    }
    parts = [part.strip().upper() for part in str(loc_id or "").split("-") if str(part or "").strip()]
    for part in parts:
        if part in type_map:
            return type_map[part]
    return "unknown"
