"""Cross-disaster relationship endpoints."""

from __future__ import annotations

import pandas as pd
from fastapi import APIRouter, Query
from fastapi.responses import JSONResponse

from mapmover.logging_analytics import logger
from mapmover.duckdb_helpers import parquet_available
from mapmover.queries.tables import select_rows
from mapmover.queries.events import select_filtered_event_rows
from mapmover.paths import GLOBAL_DIR
from mapmover.api_query_shared import json_safe
from mapmover.runtime_config import get_runtime_config
from mapmover.storage_mode import get_runtime_mode
from mapmover.queries.disaster_columns import (
    LINK_COLUMNS, LINKED_EVENT_ROW_COLUMNS, MAX_CHAIN_DEPTH,
)
from mapmover.runtime.event_payload_service import (
    _resolve_exact_event_payload, _extract_event_type, _event_relationship_rows,
    selected_disaster_links_path,
)
from mapmover.runtime.disaster_features import (
    get_earthquake_property_builders, get_landslide_property_builders,
    get_tsunami_property_builders, get_eruption_property_builders,
)
from mapmover.runtime.event_catalog_search import (
    _get_exact_event_candidates,
    _resolve_exact_event_parquet_for_candidate,
)

from mapmover.msgpack_transport import msgpack_error, msgpack_response


router = APIRouter()


EVENT_TABLES = {
    "earthquake": {
        "path": GLOBAL_DIR / "disasters/earthquakes/events.parquet",
        "builders": get_earthquake_property_builders,
    },
    "tsunami": {
        "path": GLOBAL_DIR / "disasters/tsunamis/events.parquet",
        "builders": get_tsunami_property_builders,
    },
    "volcano": {
        "path": GLOBAL_DIR / "disasters/volcanoes/events.parquet",
        "builders": get_eruption_property_builders,
    },
    "landslide": {
        "path": GLOBAL_DIR / "disasters/landslides/events.parquet",
        "builders": get_landslide_property_builders,
    },
}
EVENT_TYPE_PACK_IDS = {
    "earthquake": "earthquakes",
    "tsunami": "tsunamis",
    "volcano": "volcanoes",
    "hurricane": "hurricanes",
    "tornado": "tornadoes",
    "wildfire": "wildfires",
    "flood": "floods",
    "landslide": "landslides",
}

MAX_DISCOVERY_LIMIT = 50
DISASTER_LINK_API_PACKS = set(EVENT_TYPE_PACK_IDS.values()) - {'landslides'}
SUPPORTED_LINK_TYPES = ['triggered', 'associated']
EVENT_TYPE_ALIASES = {
    "earthquake": "earthquake",
    "earthquakes": "earthquake",
    "eq": "earthquake",
    "tsunami": "tsunami",
    "tsunamis": "tsunami",
    "volcano": "volcano",
    "volcanoes": "volcano",
    "eruption": "volcano",
    "eruptions": "volcano",
    "hurricane": "hurricane",
    "hurricanes": "hurricane",
    "storm": "hurricane",
    "tornado": "tornado",
    "tornadoes": "tornado",
    "wildfire": "wildfire",
    "wildfires": "wildfire",
    "fire": "wildfire",
    "fires": "wildfire",
    "flood": "flood",
    "floods": "flood",
    "landslide": "landslide",
    "landslides": "landslide",
}
EVENT_TYPE_LOC_TOKENS = {
    "earthquake": "EQ",
    "tsunami": "TSUN",
    "volcano": "VOLC",
    "hurricane": "HRCN",
    "tornado": "TORN",
    "wildfire": "FIRE",
    "flood": "FLOOD",
    "landslide": "LAND",
}


def _read_link_rows(links_path, column: str, loc_id: str) -> pd.DataFrame:
    return select_rows(
        links_path,
        columns=LINK_COLUMNS,
        exact_filters={column: loc_id},
    )


def _normalize_link_rows(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    if "parent_event_id" not in df.columns:
        df["parent_event_id"] = None
    if "child_event_id" not in df.columns:
        df["child_event_id"] = None
    if "parent_loc_id" in df.columns:
        mask = df["parent_event_id"].isna() | (df["parent_event_id"].astype(str).str.strip() == "")
        df.loc[mask, "parent_event_id"] = df.loc[mask, "parent_loc_id"].map(_extract_event_id)
    if "child_loc_id" in df.columns:
        mask = df["child_event_id"].isna() | (df["child_event_id"].astype(str).str.strip() == "")
        df.loc[mask, "child_event_id"] = df.loc[mask, "child_loc_id"].map(_extract_event_id)
    return df


def _extract_event_id(loc_id: str) -> str:
    parts = loc_id.split("-")
    if len(parts) >= 3:
        for i, part in enumerate(parts):
            if part in ["EQ", "TSUN", "VOLC", "HRCN", "TORN", "FIRE", "FLOOD", "LAND"]:
                return "-".join(parts[i + 1 :])
    return parts[-1] if parts else loc_id


def _normalize_event_type_filter(value: str | None) -> str | None:
    normalized = str(value or "").strip().lower()
    if not normalized:
        return None
    return EVENT_TYPE_ALIASES.get(normalized, normalized)


def _safe_float(value) -> float | None:
    if value is None or pd.isna(value):
        return None
    try:
        return float(value)
    except Exception:
        return None


def _safe_int(value) -> int | None:
    if value is None or pd.isna(value):
        return None
    try:
        return int(value)
    except Exception:
        return None


def _loc_id_like_pattern_for_event_type(event_type: str | None) -> str | None:
    normalized = _normalize_event_type_filter(event_type)
    if not normalized:
        return None
    token = EVENT_TYPE_LOC_TOKENS.get(normalized)
    if not token:
        return None
    return f"%-{token}-%"


def _event_score_from_properties(props: dict | None) -> float:
    if not isinstance(props, dict):
        return 0.0

    event_type = _normalize_event_type_filter(props.get("event_type"))
    score = 0.0

    deaths = _safe_float(props.get("deaths"))
    if deaths is not None:
        score += min(deaths, 100000.0) * 0.05

    damage = _safe_float(props.get("damage_millions"))
    if damage is not None:
        score += min(damage, 100000.0) * 0.02

    if event_type == "earthquake":
        magnitude = _safe_float(props.get("magnitude"))
        if magnitude is not None:
            score += magnitude * 100.0
    elif event_type == "tsunami":
        height = _safe_float(props.get("max_water_height_m"))
        eq_magnitude = _safe_float(props.get("eq_magnitude"))
        if height is not None:
            score += height * 80.0
        if eq_magnitude is not None:
            score += eq_magnitude * 40.0
    elif event_type == "volcano":
        vei = _safe_float(props.get("VEI"))
        if vei is not None:
            score += vei * 120.0
    elif event_type == "hurricane":
        wind = _safe_float(props.get("max_wind_kt"))
        if wind is not None:
            score += wind * 1.5
    elif event_type == "wildfire":
        area = _safe_float(props.get("area_sq_km")) or _safe_float(props.get("acres"))
        if area is not None:
            score += min(area, 1000000.0) * 0.005
    elif event_type == "flood":
        duration = _safe_float(props.get("duration_days"))
        if duration is not None:
            score += duration * 8.0

    return round(score, 2)


def _summarize_chain_node(feature: dict) -> dict:
    props = dict((feature or {}).get("properties") or {})
    return {
        "loc_id": str(props.get("loc_id") or "").strip() or None,
        "event_id": str(props.get("event_id") or _extract_event_id(str(props.get("loc_id") or ""))).strip() or None,
        "event_type": _normalize_event_type_filter(props.get("event_type")),
        "timestamp": props.get("timestamp"),
        "year": _safe_int(props.get("year")),
        "country": props.get("country"),
        "title": props.get("title") or props.get("name") or props.get("place") or props.get("volcano_name"),
        "score": _event_score_from_properties(props),
    }


def _build_chain_match(
    node_loc_ids: list[str],
    links: list[dict],
    feature_cache: dict[str, dict | None],
) -> dict | None:
    nodes: list[dict] = []
    total_score = 0.0
    for loc_id in node_loc_ids:
        feature = feature_cache.get(loc_id)
        if feature is None:
            return None
        node_summary = _summarize_chain_node(feature)
        nodes.append(node_summary)
        total_score += float(node_summary.get("score") or 0.0)

    total_confidence = 0.0
    for link in links:
        confidence = _safe_float(link.get("confidence"))
        if confidence is not None:
            total_confidence += confidence * 25.0

    score = round(total_score + total_confidence, 2)
    return {
        "score": score,
        "depth": max(0, len(nodes) - 1),
        "chain_signature": " -> ".join([str(node.get("event_type") or "unknown") for node in nodes]),
        "nodes": nodes,
        "links": links,
    }


def _selected_graph_chains(path, *, start, via, end, year_start, year_end, limit):
    columns = LINK_COLUMNS + ['derivation_method'] + [
        f'{side}_{field}' for side in ('parent', 'child') for field in ('event_type', 'year', 'title')
    ]
    edges = select_rows(path, columns=columns).to_dict('records')
    features, outgoing = {}, {}
    for row in edges:
        outgoing.setdefault(row['parent_event_id'], []).append(row)
        for side in ('parent', 'child'):
            props = {field: json_safe(row[f'{side}_{field}']) for field in
                     ('event_id', 'loc_id', 'event_type', 'year', 'title')}
            features[props['event_id']] = {'properties': props}
    matches, seen = [], set()

    def consider(*links):
        ids = (links[0]['parent_event_id'], *(link['child_event_id'] for link in links))
        if ids in seen or len(set(ids)) != len(ids):
            return
        chain = _build_chain_match(list(ids), [json_safe(link) for link in links], features)
        if _chain_matches_filters(chain, start_event_type=start, via_event_type=via,
                                  end_event_type=end, year_start=year_start, year_end=year_end):
            seen.add(ids)
            matches.append(chain)

    for row in edges:
        if start and row['parent_event_type'] != start:
            continue
        if not via:
            consider(row)
        if (via and row['child_event_type'] == via) or (not via and start and end):
            for following in outgoing.get(row['child_event_id'], []):
                consider(row, following)
    matches.sort(key=lambda item: (-item['score'], item['depth'], item['chain_signature']))
    return matches[:limit], len(matches)


def _chain_matches_filters(
    chain: dict,
    *,
    start_event_type: str | None,
    via_event_type: str | None,
    end_event_type: str | None,
    year_start: int | None,
    year_end: int | None,
) -> bool:
    nodes = chain.get("nodes") or []
    if not nodes:
        return False

    node_types = [_normalize_event_type_filter(node.get("event_type")) for node in nodes]
    if start_event_type and node_types[0] != start_event_type:
        return False
    if end_event_type and node_types[-1] != end_event_type:
        return False
    if via_event_type:
        middle_types = node_types[1:-1] if len(node_types) > 2 else []
        if via_event_type not in middle_types:
            return False

    if year_start is not None or year_end is not None:
        years = [node.get("year") for node in nodes if isinstance(node.get("year"), int)]
        if years:
            pivot_year = max(years)
            if year_start is not None and pivot_year < year_start:
                return False
            if year_end is not None and pivot_year > year_end:
                return False

    return True


def _discover_disaster_link_chains(
    *,
    start_event_type: str | None = None,
    via_event_type: str | None = None,
    end_event_type: str | None = None,
    year_start: int | None = None,
    year_end: int | None = None,
    limit: int = 10,
) -> dict:
    normalized_start = _normalize_event_type_filter(start_event_type)
    normalized_via = _normalize_event_type_filter(via_event_type)
    normalized_end = _normalize_event_type_filter(end_event_type)
    effective_limit = max(1, min(int(limit or 10), MAX_DISCOVERY_LIMIT))

    if not any([normalized_start, normalized_via, normalized_end]):
        return {
            "count": 0,
            "chains": [],
            "message": "At least one event-type filter is required",
        }

    selected_path = selected_disaster_links_path()
    if selected_path:
        chains, total = _selected_graph_chains(selected_path, start=normalized_start, via=normalized_via,
                                              end=normalized_end, year_start=year_start, year_end=year_end,
                                              limit=effective_limit)
        return {'count': len(chains), 'total_matches': total, 'chains': chains,
                'message': None if chains else 'No matching cross-disaster chains found'}
    links_path = GLOBAL_DIR / "disasters/links.parquet"
    if not parquet_available(links_path):
        return {
            "count": 0,
            "chains": [],
            "message": "Links data not available",
        }

    def load_candidate_links(*, parent_event_type: str | None = None, child_event_type: str | None = None) -> pd.DataFrame:
        parent_pattern = _loc_id_like_pattern_for_event_type(parent_event_type)
        child_pattern = _loc_id_like_pattern_for_event_type(child_event_type)
        try:
            return _normalize_link_rows(
                select_filtered_event_rows(
                    links_path,
                    columns=LINK_COLUMNS,
                    like_filters={
                        "parent_loc_id": parent_pattern,
                        "child_loc_id": child_pattern,
                    },
                )
            )
        except Exception as exc:
            runtime_mode = get_runtime_mode(get_runtime_config().get("runtime_mode", "local"))
            if runtime_mode == "cloud":
                logger.warning("Disaster link discovery parquet unavailable in cloud runtime: %s", exc)
                return pd.DataFrame(columns=LINK_COLUMNS)
            raise

    raw_candidates: list[tuple[list[str], list[dict]]] = []

    direct_df = load_candidate_links(
        parent_event_type=normalized_start,
        child_event_type=normalized_end,
    )
    if not normalized_via:
        for _, row in direct_df.iterrows():
            raw_candidates.append((
                [str(row["parent_loc_id"]), str(row["child_loc_id"])],
                [{
                    "parent_loc_id": str(row["parent_loc_id"]),
                    "child_loc_id": str(row["child_loc_id"]),
                    "parent_event_id": str(row.get("parent_event_id") or _extract_event_id(str(row["parent_loc_id"]))),
                    "child_event_id": str(row.get("child_event_id") or _extract_event_id(str(row["child_loc_id"]))),
                    "link_type": str(row.get("link_type") or "linked"),
                    "source": row.get("source"),
                    "confidence": row.get("confidence"),
                }],
            ))

    if normalized_via or (normalized_start and normalized_end):
        left_df = load_candidate_links(
            parent_event_type=normalized_start,
            child_event_type=normalized_via,
        )
        right_df = load_candidate_links(
            parent_event_type=normalized_via,
            child_event_type=normalized_end,
        )

        if not left_df.empty and not right_df.empty:
            merged = left_df.merge(
                right_df,
                left_on="child_loc_id",
                right_on="parent_loc_id",
                suffixes=("_a", "_b"),
            )
            for _, row in merged.iterrows():
                raw_candidates.append((
                    [
                        str(row["parent_loc_id_a"]),
                        str(row["child_loc_id_a"]),
                        str(row["child_loc_id_b"]),
                    ],
                    [
                        {
                            "parent_loc_id": str(row["parent_loc_id_a"]),
                            "child_loc_id": str(row["child_loc_id_a"]),
                            "parent_event_id": str(row.get("parent_event_id_a") or _extract_event_id(str(row["parent_loc_id_a"]))),
                            "child_event_id": str(row.get("child_event_id_a") or _extract_event_id(str(row["child_loc_id_a"]))),
                            "link_type": str(row.get("link_type_a") or "linked"),
                            "source": row.get("source_a"),
                            "confidence": row.get("confidence_a"),
                        },
                        {
                            "parent_loc_id": str(row["parent_loc_id_b"]),
                            "child_loc_id": str(row["child_loc_id_b"]),
                            "parent_event_id": str(row.get("parent_event_id_b") or _extract_event_id(str(row["parent_loc_id_b"]))),
                            "child_event_id": str(row.get("child_event_id_b") or _extract_event_id(str(row["child_loc_id_b"]))),
                            "link_type": str(row.get("link_type_b") or "linked"),
                            "source": row.get("source_b"),
                            "confidence": row.get("confidence_b"),
                        },
                    ],
                ))

    requested_loc_ids = sorted({
        loc_id
        for node_loc_ids, _links in raw_candidates
        for loc_id in node_loc_ids
    })
    feature_cache = _load_event_features_by_loc_ids(requested_loc_ids)

    chain_matches: list[dict] = []
    seen_signatures: set[tuple[str, ...]] = set()
    for node_loc_ids, links in raw_candidates:
        signature = tuple(node_loc_ids)
        if signature in seen_signatures:
            continue
        if any(feature_cache.get(loc_id) is None for loc_id in node_loc_ids):
            continue
        chain = _build_chain_match(node_loc_ids, links, feature_cache)
        if chain is None:
            continue
        if not _chain_matches_filters(
            chain,
            start_event_type=normalized_start,
            via_event_type=normalized_via,
            end_event_type=normalized_end,
            year_start=year_start,
            year_end=year_end,
        ):
            continue
        seen_signatures.add(signature)
        chain_matches.append(chain)

    chain_matches.sort(
        key=lambda item: (
            -float(item.get("score") or 0.0),
            int(item.get("depth") or 0),
            str(item.get("chain_signature") or ""),
        )
    )
    limited = chain_matches[:effective_limit]
    return {
        "count": len(limited),
        "total_matches": len(chain_matches),
        "chains": limited,
        "message": None if limited else "No matching cross-disaster chains found",
    }


def _build_event_feature_from_row(loc_id: str, event_type: str, config: dict, row: dict) -> dict | None:
    latitude = row.get("latitude")
    longitude = row.get("longitude")
    if pd.isna(latitude) or pd.isna(longitude):
        return None

    builder_factory = config.get("builders")
    if builder_factory:
        builders = builder_factory()
        props = {name: builder(row) for name, builder in builders.items()}
    else:
        props = {}
        for key, value in row.items():
            if value is None or pd.isna(value):
                continue
            if hasattr(value, "item"):
                value = value.item()
            if isinstance(value, pd.Timestamp):
                value = value.isoformat()
            props[key] = value
    props["event_type"] = event_type
    props["loc_id"] = props.get("loc_id") or loc_id

    return {
        "type": "Feature",
        "geometry": {
            "type": "Point",
            "coordinates": [float(longitude), float(latitude)],
        },
        "properties": props,
    }


def _prepare_linked_event_rows(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    prepared = df.copy()
    if "timestamp" in prepared.columns:
        prepared["timestamp"] = pd.to_datetime(prepared["timestamp"], errors="coerce")
    if "year" not in prepared.columns and "timestamp" in prepared.columns:
        prepared["year"] = prepared["timestamp"].dt.year
    sort_columns = [column for column in ("timestamp", "year") if column in prepared.columns]
    if sort_columns:
        ascending = [False] * len(sort_columns)
        prepared = prepared.sort_values(sort_columns, ascending=ascending, na_position="last")
    return prepared


def _load_linked_event_rows(loc_id: str) -> tuple[str | None, dict, pd.DataFrame]:
    event_type = _extract_event_type(loc_id)
    pack_id = EVENT_TYPE_PACK_IDS.get(event_type)
    if not pack_id:
        return event_type, {}, pd.DataFrame()

    candidates = _get_exact_event_candidates(pack_id=pack_id, identifier_value=loc_id)
    if not candidates:
        return event_type, {}, pd.DataFrame()

    fallback_config = EVENT_TABLES.get(event_type, {})
    for candidate in candidates:
        parquet_path, _ = _resolve_exact_event_parquet_for_candidate(candidate)
        if not parquet_available(parquet_path):
            continue
        try:
            df = select_rows(parquet_path, columns=LINKED_EVENT_ROW_COLUMNS, exact_filters={"loc_id": loc_id})
        except Exception as exc:
            logger.warning("Failed resolving linked event %s from %s: %s", loc_id, parquet_path, exc)
            continue
        if df.empty:
            continue

        candidate_event_type = str(candidate.get("event_type") or event_type or "").strip().lower()
        config = dict(fallback_config)
        return candidate_event_type, config, _prepare_linked_event_rows(df)

    return event_type, fallback_config, pd.DataFrame()


def _load_event_feature_by_loc_id(loc_id: str) -> dict | None:
    event_type, config, df = _load_linked_event_rows(loc_id)
    if not event_type or df.empty:
        return None

    row = df.iloc[0].to_dict()
    if not config and event_type not in EVENT_TABLES:
        config = {}
    return _build_event_feature_from_row(loc_id, event_type, config, row)


def _load_event_features_by_loc_ids(loc_ids: list[str]) -> dict[str, dict | None]:
    requested = [str(loc_id) for loc_id in loc_ids if str(loc_id or "").strip()]
    result: dict[str, dict | None] = {loc_id: None for loc_id in requested}
    if not requested:
        return result

    for loc_id in requested:
        result[loc_id] = _load_event_feature_by_loc_id(loc_id)

    return result


def _read_related_rows_for_loc_id(loc_id: str) -> pd.DataFrame:
    links_path = GLOBAL_DIR / "disasters/links.parquet"
    if not parquet_available(links_path):
        return pd.DataFrame(columns=LINK_COLUMNS + ["direction", "related_loc_id"])

    children = _normalize_link_rows(_read_link_rows(links_path, "parent_loc_id", loc_id).copy())
    parents = _normalize_link_rows(_read_link_rows(links_path, "child_loc_id", loc_id).copy())

    if children.empty or "parent_loc_id" not in children.columns:
        children = pd.DataFrame(columns=LINK_COLUMNS)
    children["direction"] = "triggered"
    children["related_loc_id"] = children["child_loc_id"]

    if parents.empty or "child_loc_id" not in parents.columns:
        parents = pd.DataFrame(columns=LINK_COLUMNS)
    parents["direction"] = "triggered_by"
    parents["related_loc_id"] = parents["parent_loc_id"]

    frames = [frame for frame in (children, parents) if not frame.empty]
    if not frames:
        return pd.DataFrame(columns=LINK_COLUMNS + ["direction", "related_loc_id"])
    return pd.concat(frames, ignore_index=True)


def _filter_related_rows_for_popup(
    root_loc_id: str,
    related_rows: pd.DataFrame,
    *,
    cross_type_only: bool = True,
) -> pd.DataFrame:
    if related_rows.empty or not cross_type_only:
        return related_rows

    root_event_type = _extract_event_type(root_loc_id)
    if not root_event_type or root_event_type == "unknown":
        return related_rows

    filtered_rows = related_rows[
        related_rows["related_loc_id"].map(_extract_event_type) != root_event_type
    ].copy()
    return filtered_rows


def _build_chain_payload(root_loc_id: str, depth: int, *, cross_type_only: bool = True) -> dict:
    effective_depth = max(1, min(int(depth or 1), MAX_CHAIN_DEPTH))
    queue: list[tuple[str, int]] = [(root_loc_id, 0)]
    visited_nodes: set[str] = set()
    feature_by_loc_id: dict[str, dict] = {}
    chain_links: list[dict] = []
    seen_edges: set[tuple[str, str, str]] = set()

    while queue:
        current_loc_id, current_depth = queue.pop(0)
        if current_loc_id in visited_nodes:
            continue
        visited_nodes.add(current_loc_id)

        feature = _load_event_feature_by_loc_id(current_loc_id)
        if feature is not None:
            feature["properties"]["chain_depth"] = current_depth
            feature_by_loc_id[current_loc_id] = feature

        if current_depth >= effective_depth:
            continue

        related_rows = _read_related_rows_for_loc_id(current_loc_id)
        related_rows = _filter_related_rows_for_popup(
            current_loc_id,
            related_rows,
            cross_type_only=cross_type_only,
        )
        if related_rows.empty:
            continue

        for _, row in related_rows.iterrows():
            parent_loc_id = row.get("parent_loc_id")
            child_loc_id = row.get("child_loc_id")
            parent_event_id = row.get("parent_event_id") or _extract_event_id(str(parent_loc_id))
            child_event_id = row.get("child_event_id") or _extract_event_id(str(child_loc_id))
            link_type = row.get("link_type") or "linked"
            direction = row.get("direction") or "linked"
            related_loc_id = row.get("related_loc_id")
            if not parent_loc_id or not child_loc_id or not related_loc_id:
                continue

            edge_key = (str(parent_loc_id), str(child_loc_id), str(link_type))
            if edge_key not in seen_edges:
                seen_edges.add(edge_key)
                chain_links.append(
                    {
                        "parent_loc_id": str(parent_loc_id),
                        "child_loc_id": str(child_loc_id),
                        "parent_event_id": str(parent_event_id) if parent_event_id else None,
                        "child_event_id": str(child_event_id) if child_event_id else None,
                        "related_loc_id": str(related_loc_id),
                        "link_type": str(link_type),
                        "direction": str(direction),
                        "source": row.get("source"),
                        "confidence": row.get("confidence"),
                    }
                )

            if related_loc_id not in visited_nodes:
                queue.append((str(related_loc_id), current_depth + 1))

    source_feature = feature_by_loc_id.get(root_loc_id)
    related_features = [
        feature
        for loc_id, feature in feature_by_loc_id.items()
        if loc_id != root_loc_id
    ]

    return {
        "source": source_feature,
        "features": [source_feature] + related_features if source_feature is not None else related_features,
        "links": chain_links,
        "depth": effective_depth,
        "count": len(related_features),
    }


def _extract_exact_event_reference(payload: dict | None) -> dict | None:
    if not isinstance(payload, dict):
        return None

    geojson = payload.get("geojson")
    if not isinstance(geojson, dict):
        return None
    features = geojson.get("features")
    if not isinstance(features, list) or not features:
        return None
    feature = features[0]
    if not isinstance(feature, dict):
        return None
    props = feature.get("properties")
    if not isinstance(props, dict):
        return None

    loc_id = str(props.get("loc_id") or "").strip()
    if not loc_id and not selected_disaster_links_path():
        return None

    return {
        "event_id": str(props.get("event_id") or "").strip() or None,
        "loc_id": loc_id,
        "pack_id": str(payload.get("pack_id") or "").strip() or None,
        "source_id": str(payload.get("source_id") or "").strip() or None,
        "event_type": str(payload.get("event_type") or props.get("event_type") or "").strip() or None,
    }


def _resolve_exact_event_reference(identifier_value: str, *, pack_id: str | None = None) -> dict | None:
    payload = _resolve_exact_event_payload(identifier_value, pack_id=pack_id)
    if payload is None:
        return None
    return _extract_exact_event_reference(payload)


def _build_related_events_payload(loc_id: str, *, cross_type_only: bool = True, event_id: str | None = None) -> dict:
    if event_id and selected_disaster_links_path():
        links = _event_relationship_rows(event_id, depth=1, limit=100)['links']
        related = [dict(loc_id=row['related_loc_id'], event_id=row['related_event_id'],
                        event_type=row['related_event_type'], link_type=row['relationship'],
                        direction=('associated' if row['relationship'] == 'associated' else
                                   'triggered' if row['direction'] == 'outgoing' else 'triggered_by'),
                        source=row['source'], confidence=row['confidence'], method=row['method'],
                        **({'next_call': row['next_call']} if 'next_call' in row else {})) for row in links]
        counts = pd.Series([row['event_type'] for row in related], dtype='object').value_counts().to_dict()
        return dict(event_id=event_id, related=related, count=len(related), by_type=counts,
                    cross_type_only=cross_type_only, message=None if related else 'No cross-disaster links found for this event')
    if not loc_id:
        return {"event_id": loc_id, "related": [], "count": 0, "message": "Missing event loc_id"}

    links_path = GLOBAL_DIR / "disasters/links.parquet"
    if not parquet_available(links_path):
        return {"event_id": loc_id, "related": [], "count": 0, "message": "Links data not available"}

    try:
        children = _normalize_link_rows(_read_link_rows(links_path, "parent_loc_id", loc_id).copy())
        parents = _normalize_link_rows(_read_link_rows(links_path, "child_loc_id", loc_id).copy())
    except Exception as exc:
        runtime_mode = get_runtime_mode(get_runtime_config().get("runtime_mode", "local"))
        if runtime_mode == "cloud":
            logger.warning("Related events links parquet unavailable in cloud runtime: %s", exc)
            return {
                "event_id": loc_id,
                "related": [],
                "count": 0,
                "message": "Related-disaster links are not available in the published runtime data.",
            }
        raise

    if children.empty or "parent_loc_id" not in children.columns:
        children = pd.DataFrame(columns=LINK_COLUMNS)
    children["direction"] = "triggered"
    children["related_loc_id"] = children["child_loc_id"]

    if parents.empty or "child_loc_id" not in parents.columns:
        parents = pd.DataFrame(columns=LINK_COLUMNS)
    parents["direction"] = "triggered_by"
    parents["related_loc_id"] = parents["parent_loc_id"]

    frames = [frame for frame in (children, parents) if not frame.empty]
    if not frames:
        related = pd.DataFrame(columns=LINK_COLUMNS + ["direction", "related_loc_id"])
    else:
        related = pd.concat(frames, ignore_index=True)
    related = _filter_related_rows_for_popup(
        loc_id,
        related,
        cross_type_only=cross_type_only,
    )
    if len(related) == 0:
        message = (
            "No cross-disaster links found for this event in links.parquet"
            if cross_type_only
            else "No related disasters found for this event in links.parquet"
        )
        return {
            "event_id": loc_id,
            "related": [],
            "count": 0,
            "by_type": {},
            "cross_type_only": cross_type_only,
            "message": message,
        }

    related_list = []
    for _, row in related.iterrows():
        related_loc_id = row["related_loc_id"]
        related_list.append(
            {
                "loc_id": related_loc_id,
                "event_id": (
                    row.get("child_event_id") if row["direction"] == "triggered" else row.get("parent_event_id")
                ) or _extract_event_id(related_loc_id),
                "event_type": _extract_event_type(related_loc_id),
                "link_type": row["link_type"],
                "direction": row["direction"],
                "source": row["source"],
                "confidence": row["confidence"],
            }
        )

    type_counts = {}
    for item in related_list:
        event_type = item["event_type"]
        type_counts[event_type] = type_counts.get(event_type, 0) + 1

    return {
        "event_id": loc_id,
        "related": related_list,
        "count": len(related_list),
        "by_type": type_counts,
        "cross_type_only": cross_type_only,
        "message": None,
    }


def _build_related_chain_response(loc_id: str, *, depth: int, cross_type_only: bool = True,
                                  event_id: str | None = None, pack_id: str | None = None) -> dict:
    if event_id and selected_disaster_links_path():
        result = _event_relationship_rows(event_id, depth=depth, limit=50)

        def feature(identifier, pack, chain_depth):
            event = _resolve_exact_event_payload(identifier, pack_id=pack) or {}
            for item in (event.get('geojson') or {}).get('features', []):
                item['properties']['chain_depth'] = chain_depth
                return item
            return None

        root = feature(event_id, pack_id, 0)
        features = {event_id: root} if root else {}
        edges = []
        for row in result['links']:
            related_id = row['related_event_id']
            if related_id not in features:
                item = feature(related_id, EVENT_TYPE_PACK_IDS.get(row['related_event_type']), row['depth'])
                if item:
                    features[related_id] = item
            edges.append({**row, 'link_type': row['relationship'],
                          'direction': ('associated' if row['relationship'] == 'associated' else
                                        'triggered' if row['direction'] == 'outgoing' else 'triggered_by')})
        payload = dict(features=list(features.values()), source=root, links=edges, depth=result['depth'],
                       count=len(features)-int(root is not None))
    else:
        payload = _build_chain_payload(loc_id, depth, cross_type_only=cross_type_only)
    return {
        "type": "FeatureCollection",
        "features": payload["features"],
        "source": payload["source"],
        "links": payload["links"],
        "depth": payload["depth"],
        "count": payload["count"],
        "cross_type_only": cross_type_only,
        "loc_id": loc_id,
    }


@router.get("/api/events/related/{loc_id:path}")
async def get_related_events(loc_id: str, cross_type_only: bool = Query(default=True), event_id: str | None = None):
    """Get related disaster events for a given event loc_id."""
    try:
        return msgpack_response(_build_related_events_payload(loc_id, cross_type_only=cross_type_only, event_id=event_id))
    except Exception as e:
        logger.error(f"Error fetching related events for {loc_id}: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/events/by-loc/{loc_id:path}")
async def get_event_by_loc_id(loc_id: str, event_id: str | None = None, event_type: str | None = None):
    """Resolve a linked disaster event into a map-ready feature using canonical loc_id."""
    try:
        if not loc_id:
            return msgpack_error("Missing event loc_id", 400)

        if event_id and selected_disaster_links_path():
            payload = _resolve_exact_event_payload(event_id, pack_id=EVENT_TYPE_PACK_IDS.get(event_type)) or {}
            feature = next(iter((payload.get('geojson') or {}).get('features', [])), None)
        else:
            feature = _load_event_feature_by_loc_id(loc_id)
        if feature is None:
            return msgpack_error(f"Linked event {loc_id} could not be resolved", 404)

        return msgpack_response(
            {
                "type": "FeatureCollection",
                "features": [feature],
                "event_type": feature["properties"].get("event_type"),
                "loc_id": loc_id,
            }
        )
    except Exception as e:
        logger.error(f"Error resolving linked event {loc_id}: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/events/exact/{event_id:path}")
async def get_event_by_exact_id(event_id: str, pack_id: str | None = Query(default=None)):
    """Resolve one stable event id across canonical event sources."""
    try:
        if not event_id:
            return msgpack_error("Missing event id", 400)

        payload = _resolve_exact_event_payload(event_id, pack_id=pack_id)
        if payload is None:
            scope_text = f" in pack {pack_id}" if pack_id else ""
            return msgpack_error(f"Event {event_id} was not found{scope_text}", 404)

        return msgpack_response(payload)
    except Exception as e:
        logger.error(f"Error resolving exact event {event_id}: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/events/chain/{loc_id:path}")
async def get_related_event_chain(
    loc_id: str,
    depth: int = 1,
    cross_type_only: bool = Query(default=True),
    event_id: str | None = None,
    event_type: str | None = None,
):
    """Resolve a linked disaster chain into map-ready features and edges."""
    try:
        if not loc_id:
            return msgpack_error("Missing event loc_id", 400)

        payload = _build_related_chain_response(
            loc_id,
            depth=depth,
            cross_type_only=cross_type_only,
            event_id=event_id,
            pack_id=EVENT_TYPE_PACK_IDS.get(event_type),
        )
        if payload["source"] is None:
            return msgpack_error(f"Linked event {loc_id} could not be resolved", 404)
        return msgpack_response(payload)
    except Exception as e:
        logger.error(f"Error building linked event chain for {loc_id}: {e}")
        return msgpack_error(str(e), 500)


@router.get("/api/v1/disaster-links/event/{event_id:path}")
async def get_disaster_links_for_exact_event(
    event_id: str,
    pack_id: str | None = Query(default=None),
    cross_type_only: bool = Query(default=True),
):
    """Resolve one exact disaster event id into related-link rows."""
    try:
        if not str(event_id or "").strip():
            return JSONResponse({"error": "Missing event id"}, status_code=400)

        reference = _resolve_exact_event_reference(event_id, pack_id=pack_id)
        if reference is None:
            scope_text = f" in pack {pack_id}" if pack_id else ""
            return JSONResponse({"error": f"Event {event_id} was not found{scope_text}"}, status_code=404)

        resolved_pack_id = str(reference.get("pack_id") or "").strip().lower()
        if resolved_pack_id not in DISASTER_LINK_API_PACKS:
            return JSONResponse(
                {
                    "error": f"Shared disaster links are not published for pack {resolved_pack_id or pack_id or 'unknown'}"
                },
                status_code=400,
            )

        payload = _build_related_events_payload(
            str(reference["loc_id"]),
            cross_type_only=cross_type_only,
            event_id=reference['event_id'],
        )
        payload.update(
            {
                "query_event_id": str(event_id),
                "resolved_event": reference,
                "supported_link_types": SUPPORTED_LINK_TYPES,
                "default_cross_type_only": True,
                "cross_hazard_only": True,
            }
        )
        return JSONResponse(payload)
    except Exception as e:
        logger.error(f"Error fetching public disaster links for {event_id}: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@router.get("/api/v1/disaster-links/chain/{event_id:path}")
async def get_disaster_link_chain_for_exact_event(
    event_id: str,
    pack_id: str | None = Query(default=None),
    depth: int = Query(default=1, ge=1, le=MAX_CHAIN_DEPTH),
    cross_type_only: bool = Query(default=True),
):
    """Resolve one exact disaster event id into a related-link chain payload."""
    try:
        if not str(event_id or "").strip():
            return JSONResponse({"error": "Missing event id"}, status_code=400)

        reference = _resolve_exact_event_reference(event_id, pack_id=pack_id)
        if reference is None:
            scope_text = f" in pack {pack_id}" if pack_id else ""
            return JSONResponse({"error": f"Event {event_id} was not found{scope_text}"}, status_code=404)

        resolved_pack_id = str(reference.get("pack_id") or "").strip().lower()
        if resolved_pack_id not in DISASTER_LINK_API_PACKS:
            return JSONResponse(
                {
                    "error": f"Shared disaster links are not published for pack {resolved_pack_id or pack_id or 'unknown'}"
                },
                status_code=400,
            )

        payload = _build_related_chain_response(
            str(reference["loc_id"]),
            depth=depth,
            cross_type_only=cross_type_only,
            event_id=reference['event_id'],
            pack_id=resolved_pack_id,
        )
        if payload["source"] is None:
            return JSONResponse({"error": f"Linked event {reference['loc_id']} could not be resolved"}, status_code=404)

        payload.update(
            {
                "query_event_id": str(event_id),
                "resolved_event": reference,
                "supported_link_types": SUPPORTED_LINK_TYPES,
                "default_cross_type_only": True,
                "cross_hazard_only": True,
            }
        )
        return JSONResponse(payload)
    except Exception as e:
        logger.error(f"Error building public disaster link chain for {event_id}: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@router.get("/api/v1/disaster-links/search")
async def search_disaster_link_chains(
    start_event_type: str | None = Query(default=None),
    via_event_type: str | None = Query(default=None),
    end_event_type: str | None = Query(default=None),
    year_start: int | None = Query(default=None),
    year_end: int | None = Query(default=None),
    limit: int = Query(default=10, ge=1, le=MAX_DISCOVERY_LIMIT),
):
    """Discover ranked cross-disaster chains without requiring a seed event id."""
    try:
        normalized_year_start = _safe_int(year_start)
        normalized_year_end = _safe_int(year_end)
        normalized_limit = _safe_int(limit) or 10
        payload = _discover_disaster_link_chains(
            start_event_type=start_event_type,
            via_event_type=via_event_type,
            end_event_type=end_event_type,
            year_start=normalized_year_start,
            year_end=normalized_year_end,
            limit=normalized_limit,
        )
        payload.update(
            {
                "query": {
                    "start_event_type": _normalize_event_type_filter(start_event_type),
                    "via_event_type": _normalize_event_type_filter(via_event_type),
                    "end_event_type": _normalize_event_type_filter(end_event_type),
                    "year_start": normalized_year_start,
                    "year_end": normalized_year_end,
                    "limit": normalized_limit,
                },
                "supported_link_types": SUPPORTED_LINK_TYPES,
                "cross_hazard_only": True,
            }
        )
        if payload.get("message") == "At least one event-type filter is required":
            return JSONResponse(payload, status_code=400)
        return JSONResponse(payload)
    except Exception as e:
        logger.error("Error searching public disaster links: %s", e)
        return JSONResponse({"error": str(e)}, status_code=500)
