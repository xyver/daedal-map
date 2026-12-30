"""Bounded, exact loc_id identity and direct-relationship reads for MCP."""

from __future__ import annotations

from datetime import date
import math
from typing import Any
import re

from contracts.mcp_surface import public_geometry_family_id
from .relationship_selection import EDITION_SCOPED_OVERLAP, bind_electoral_window, edge_in_window, select_measured_edges

from .reference_graph import (
    ReferenceRouteUnavailable,
    identities,
    indexed_public_alias_candidates,
    lifecycle_info,
    relationship_identifier,
    relationships_for_loc_id,
)


CONNECTION_LIMIT = 50
MAX_CONNECTION_OFFSET = 10000
OVERLAP_MEASUREMENT_FIELDS = (
    "intersection_area", "source_area_share", "target_area_share", "is_primary",
    "primary_policy", "area_crs", "source_centroid_target_loc_id",
)
OVERLAP_NUMERIC_FIELDS = ("intersection_area", "source_area_share", "target_area_share")
SIDECHAIN_FAMILIES = {"place_or_municipality", "postal_area"}
HISTORICAL_USA_PARENT_KEYS = {
    "admin_2": ("admin_1", r"USA-[A-Z]{2}"),
    "admin_3": ("admin_2", r"USA-[A-Z]{2}-[0-9]{3}"),
}

# Relationship partitions retain the provider's native family labels so they
# can be routed without scanning unrelated partitions.  Public responses use
# the same family vocabulary as the geometry tools, while retaining that raw
# label separately for provenance and exact filtering.
def _connection_family_map(catalog: dict, scope: str) -> dict[str, str]:
    families: dict[str, set[str]] = {}
    for bank in catalog.get("geometry_banks") or ():
        if bank.get("scope") != scope:
            continue
        native = bank.get("implementation_family")
        canonical = bank.get("family_id")
        if native and canonical:
            families.setdefault(native, set()).add(canonical)
    return {native: next(iter(values)) for native, values in families.items() if len(values) == 1}


def _overlap_edition_pair(vintage: Any) -> dict[str, str]:
    if not isinstance(vintage, str):
        return {}
    labels = vintage.split("@")
    if len(labels) != 2 or not all(labels):
        return {}
    return {"source_edition": labels[0], "target_edition": labels[1]}


def _select_connection_editions(edges, canonical, identity, family_map, as_of, identity_cache=None):
    electoral_ids = set()
    for edge in edges:
        for end in ("source", "target"):
            family = edge.get(f"{end}_family")
            loc_id = edge.get(f"{end}_loc_id")
            if loc_id and loc_id != canonical and family_map.get(family, family) == "electoral_district":
                electoral_ids.add(loc_id)
    if identity_cache is None:
        identity_cache = {}
    identity_cache[canonical] = identity
    missing = sorted(electoral_ids - identity_cache.keys())
    if missing:
        identity_cache.update(dict.fromkeys(missing, {}))
        identity_cache.update((row["loc_id"], row) for row in identities(missing, require_route=True))
    effective_date = as_of or date.today()
    selected_edges = []
    for edge in edges:
        bound = bind_electoral_window(edge, identity_cache)
        dated_counterpart = (bound.get("validity_basis") and any(
            bound.get(f"{end}_loc_id") in electoral_ids for end in ("source", "target")
        ))
        if as_of or dated_counterpart:
            if not edge_in_window(bound, effective_date):
                continue
        selected_edges.append(bound)
    return select_measured_edges(selected_edges, as_of=as_of)


def _attach_overlap_identity_metadata(connections: list[dict[str, Any]], identity_cache: dict | None = None) -> None:
    """Label measured counterparts from the selected graph and attach edition-matched banks."""
    related = []
    for connection in connections:
        loc_id = connection.get("loc_id")
        endpoint = "source" if connection.get("direction") == "incoming" else "target"
        edition = connection.get(f"{endpoint}_edition")
        if loc_id and connection.get("overlap_evidence"):
            related.append((connection, loc_id, edition))
    if not related:
        return

    from .geometry_catalog import geometry_bank_lineage

    by_id = {} if identity_cache is None else identity_cache
    missing = sorted({loc_id for _, loc_id, _ in related} - by_id.keys())
    if missing:
        try:
            rows = identities(missing, require_route=True)
        except Exception:
            # Optional counterpart labels must never hide measured relationships.
            rows = []
        by_id.update((row["loc_id"], row) for row in rows)
    banks: dict[str, str | None] = {}
    for connection, loc_id, edition in related:
        row = by_id.get(loc_id, {})
        edition_matches = bool(edition and row.get("source_vintage") == edition)
        if row.get("name"):
            connection["name"] = row["name"]
            if not edition_matches:
                connection["name_basis"] = "selected_graph_identity"
        if edition_matches and row.get("admin_level") is not None:
            connection["admin_level"] = row["admin_level"]
        reference = row.get("geometry_bank")
        if not edition_matches or not reference or not connection.get("relationship_id"):
            continue
        if reference not in banks:
            banks[reference] = geometry_bank_lineage(reference).get("bank_id")
        if banks[reference]:
            connection["bank_id"] = banks[reference]


def _connection(edge: dict[str, Any], canonical: str,
                family_map: dict[str, str] | None = None) -> dict[str, Any]:
    outgoing = str(edge.get("source_loc_id") or "").upper() == canonical
    raw_family = edge.get("target_family") if outgoing else edge.get("source_family")
    declared = edge.get("relationship_type") or edge.get("relationship")
    measured_overlap = edge.get("intersection_area") is not None
    relationship_type = declared or ("spatial_overlap" if measured_overlap else "unclassified")
    if relationship_type == "strict_parent":
        kind = "within" if outgoing else "contains"
    elif relationship_type in {"spatial_overlap", "overlap"}:
        kind = "overlaps"
    elif relationship_type in {"adjacent", "adjacency"}:
        kind = "adjacent"
    elif relationship_type == "official_membership":
        kind = "membership"
    elif relationship_type == "complete_annexation":
        kind = "successor"
    else:
        kind = relationship_type
    result = {
        "loc_id": edge.get("target_loc_id") if outgoing else edge.get("source_loc_id"),
        "family": public_geometry_family_id((family_map or {}).get(raw_family, raw_family)),
        **({"source_family": raw_family} if raw_family else {}),
        "direction": "outgoing" if outgoing else "incoming",
        "relationship_type": relationship_type,
        "relationship_kind": kind,
        "relationship_subtype": edge.get("relationship_subtype"),
        **relationship_identifier(edge),
        "relationship_vintage": edge.get("relationship_vintage"),
        "valid_from": edge.get("valid_from"),
        "valid_to": edge.get("valid_to"),
        "authority": edge.get("authority"),
    }
    if edge.get("method") is not None:
        result["relationship_method"] = edge["method"]
    for endpoint in ("source", "target"):
        edition = edge.get(f"{endpoint}_edition") or edge.get(f"{endpoint}_release")
        if isinstance(edition, str) and edition:
            result[f"{endpoint}_edition"] = edition
    if measured_overlap:
        for field, value in _overlap_edition_pair(edge.get("relationship_vintage")).items():
            result.setdefault(field, value)
        result["overlap_evidence"] = {
            key: edge[key] for key in OVERLAP_MEASUREMENT_FIELDS if edge.get(key) is not None
        }
        share = edge.get("source_area_share" if outgoing else "target_area_share")
        if share is not None:
            result["share_of_queried_place"] = share
        other = str(result.get("loc_id") or "").upper().split("-")
        subject = canonical.split("-")
        if (len(other) > 2 and len(subject) > 2 and other[0] == subject[0]
                and re.fullmatch(r"[A-Z]{2}", other[1]) and re.fullmatch(r"[A-Z]{2}", subject[1])
                and other[1] != subject[1]):
            result["identifier_scope_note"] = (
                "The province segment is part of the feature identifier, not a boundary test; "
                "the measured overlap can cross provincial boundaries."
            )
    if edge.get("time_zone_connection_group"):
        result["time_zone_note"] = (
            "This connection groups standard and daylight variants with matching spatial coverage. "
            "The two loc_ids remain in time_zone_variants; overlap alone does not select a date's offset."
        )
    elif re.search(r"-TIMEZONE-(?:ADT|AST)$", str(result.get("loc_id") or ""), re.IGNORECASE):
        result["time_zone_note"] = (
            "ADT and AST are daylight and standard variants of Atlantic Time. "
            "A spatial overlap alone does not identify which offset applies on a date."
        )
    for field in ("source_years", "relationship_vintages", "validity_windows", "temporal_evidence_note",
                  "time_zone_variants", "time_zone_connection_group", "overlap_editions", "validity_basis"):
        if field in edge:
            result[field] = edge[field]
    return result


def _collapse_temporal_parent_edges(edges: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Show one logical parent link while preserving its source-edition evidence."""
    collapsed: list[dict[str, Any]] = []
    positions: dict[tuple[str, str, str], int] = {}
    for edge in edges:
        if edge.get("relationship_type") != "strict_parent":
            collapsed.append(edge)
            continue
        key = (str(edge.get("source_loc_id") or ""), str(edge.get("target_loc_id") or ""),
               str(edge.get("relationship_subtype") or ""))
        if key not in positions:
            positions[key] = len(collapsed)
            collapsed.append(dict(edge))
            chosen = collapsed[-1]
            chosen["source_years"] = []
            chosen["relationship_vintages"] = []
            chosen["validity_windows"] = []
        chosen = collapsed[positions[key]]
        vintage = edge.get("relationship_vintage")
        if vintage is not None and vintage not in chosen["relationship_vintages"]:
            chosen["relationship_vintages"].append(vintage)
        match = re.search(r"(?:19|20)\d{2}", str(vintage or edge.get("valid_from") or ""))
        if match:
            year = int(match.group())
            if year not in chosen["source_years"]:
                chosen["source_years"].append(year)
        window = {"valid_from": edge.get("valid_from"), "valid_to": edge.get("valid_to")}
        if (window["valid_from"] is not None or window["valid_to"] is not None) and window not in chosen["validity_windows"]:
            chosen["validity_windows"].append(window)
    for edge in collapsed:
        if edge.get("relationship_type") == "strict_parent":
            edge["source_years"].sort()
            if not edge["validity_windows"] and edge["source_years"]:
                edge["temporal_evidence_note"] = (
                    "The graph records this parent link in the listed source editions; "
                    "it does not provide exact relationship validity dates."
                )
            if len(edge["relationship_vintages"]) > 1:
                edge["relationship_vintage"] = None
                edge["valid_from"] = None
                edge["valid_to"] = None
    return collapsed


def _collapse_matching_overlap_editions(edges: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Group repeated overlaps and retain each distinct edition's measurements."""
    groups: dict[tuple[Any, ...], list[list[dict[str, Any]]]] = {}
    for edge in edges:
        kind = edge.get("relationship_type") or edge.get("relationship")
        if (kind not in {"spatial_overlap", "overlap"} or edge.get("intersection_area") is None
                or edge.get("time_zone_connection_group")):
            continue
        key = tuple(edge.get(field) for field in (
            "source_loc_id", "target_loc_id", "source_family", "target_family",
            "relationship_subtype", "authority",
            *(name for name in OVERLAP_MEASUREMENT_FIELDS if name not in OVERLAP_NUMERIC_FIELDS),
        )) + (kind,)
        groups.setdefault(key, [])
        for rows in groups[key]:
            electoral = "electoral_district" in (edge.get("source_family"), edge.get("target_family"))
            if electoral or all(_same_measurement(rows[0].get(field), edge.get(field)) for field in OVERLAP_NUMERIC_FIELDS):
                rows.append(edge)
                break
        else:
            groups[key].append([edge])

    grouped: dict[int, dict[str, Any]] = {}
    skipped: set[int] = set()
    for rows in (rows for partitions in groups.values() for rows in partitions):
        vintages = list(dict.fromkeys(row.get("relationship_vintage") for row in rows))
        if len(vintages) < 2 or not all(vintages):
            continue
        editions = [
            {**{field: row.get(field) for field in (
                "relationship_vintage", "valid_from", "valid_to", *OVERLAP_NUMERIC_FIELDS,
            )}, **relationship_identifier(row), **_overlap_edition_pair(row.get("relationship_vintage"))}
            for row in rows
        ]
        grouped[id(rows[0])] = {
            **rows[0], "relationship_id": None, "relationship_vintage": None,
            "valid_from": None, "valid_to": None, "relationship_vintages": vintages,
            "overlap_editions": editions,
        }
        skipped.update(id(row) for row in rows[1:])
    return [grouped.get(id(edge), edge) for edge in edges if id(edge) not in skipped]


def _same_measurement(left: Any, right: Any) -> bool:
    if left is None or right is None:
        return left is right
    try:
        return math.isclose(float(left), float(right), rel_tol=1e-9, abs_tol=1e-12)
    except (TypeError, ValueError):
        return False


def _measured_admin_containment(edges: list[dict[str, Any]], canonical: str,
                                family_map: dict[str, str]) -> list[dict[str, Any]]:
    from .relationship_selection import MINIMUM_CONTAINMENT_SHARE

    matches = {}
    for edge in edges:
        outgoing = str(edge.get("source_loc_id") or "").upper() == canonical
        source_family = edge.get("target_family" if outgoing else "source_family")
        family = family_map.get(source_family, source_family)
        if family not in {"admin_2", "admin_3"}:
            continue
        connection = _connection(edge, canonical)
        if connection["relationship_kind"] != "overlaps" or not connection["loc_id"]:
            continue
        field = "source_area_share" if connection["direction"] == "outgoing" else "target_area_share"
        share = (connection.get("overlap_evidence") or {}).get(field)
        if not isinstance(share, (int, float)) or not MINIMUM_CONTAINMENT_SHARE <= share <= 1 + 1e-8:
            continue
        matches[connection["loc_id"]] = {
            "loc_id": connection["loc_id"], "family": family,
            "basis": "measured_overlap", "share_of_queried_place": share,
        }
    return [matches[key] for key in sorted(matches)]


def _collapse_seasonal_time_zone_edges(edges: list[dict[str, Any]], canonical: str) -> list[dict[str, Any]]:
    """Present standard/daylight aliases as one logical spatial connection.

    Preserve both IDs and their separate area shares. Group only a complete
    pair with matching geometry evidence; partial or differing shapes remain
    independent edges.
    """
    pairs: dict[tuple[Any, ...], list[int]] = {}
    for index, edge in enumerate(edges):
        outgoing = str(edge.get("source_loc_id") or "").upper() == canonical
        other = str(edge.get("target_loc_id") if outgoing else edge.get("source_loc_id") or "")
        match = re.fullmatch(r"(.+-TIMEZONE-)([A-Z])([DS])T", other.upper())
        if not match or edge.get("intersection_area") is None:
            continue
        key = (match.group(1), match.group(2), outgoing,
               str(edge.get("relationship_type") or edge.get("relationship") or ""),
               str(edge.get("relationship_vintage") or ""),
               str(edge.get("valid_from") or ""), str(edge.get("valid_to") or ""))
        pairs.setdefault(key, []).append(index)
    replacements: dict[int, dict[str, Any]] = {}
    skipped: set[int] = set()
    for indices in pairs.values():
        if len(indices) != 2:
            continue
        first, second = (edges[index] for index in indices)
        codes = {
            str((edge.get("target_loc_id") if str(edge.get("source_loc_id") or "").upper() == canonical
                 else edge.get("source_loc_id")) or "")[-3:].upper()
            for edge in (first, second)
        }
        if len(codes) != 2 or {code[-2:] for code in codes} != {"DT", "ST"}:
            continue
        def same_share(field: str) -> bool:
            left, right = first.get(field), second.get(field)
            if left is None or right is None:
                return left is None and right is None
            try:
                return abs(float(left) - float(right)) <= 0.000001
            except (TypeError, ValueError):
                return False
        # Zone extents can differ even when they cover the queried place in
        # nearly the same way. Preserve each zone's shares in the variants.
        subject_is_source = str(first.get("source_loc_id") or "").upper() == canonical
        queried_share = "source_area_share" if subject_is_source else "target_area_share"
        try:
            left_area = float(first["intersection_area"])
            right_area = float(second["intersection_area"])
            same_intersection = abs(left_area - right_area) <= max(abs(left_area), abs(right_area), 1.0) * 0.000001
        except (TypeError, ValueError, KeyError):
            same_intersection = False
        if not same_share(queried_share) or not same_intersection:
            continue
        chosen = dict(first)
        chosen["relationship_id"] = None
        chosen["time_zone_connection_group"] = True
        chosen["time_zone_variants"] = [
            {"loc_id": edge.get("target_loc_id") if str(edge.get("source_loc_id") or "").upper() == canonical
             else edge.get("source_loc_id"),
             "relationship_id": edge.get("relationship_id"),
             "intersection_area": edge.get("intersection_area"),
             "source_area_share": edge.get("source_area_share"),
             "target_area_share": edge.get("target_area_share")}
            for edge in (first, second)
        ]
        replacements[indices[0]] = chosen
        skipped.add(indices[1])
    return [replacements.get(index, edge) for index, edge in enumerate(edges) if index not in skipped]


def _share_repeated_child_edition_evidence(connections: list[dict[str, Any]]) -> dict[str, Any]:
    """Keep repeated child edition lists once per page while retaining each edge."""
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = {}
    for item in connections:
        if item.get("relationship_kind") != "contains" or not item.get("source_years"):
            continue
        key = (str(item.get("source_years")), str(item.get("relationship_vintages")),
               str(item.get("validity_windows")))
        groups.setdefault(key, []).append(item)
    shared: dict[str, Any] = {}
    for rows in groups.values():
        if len(rows) < 3:
            continue
        ref = f"child_admin_spine_{len(shared) + 1}"
        shared[ref] = {
            field: rows[0][field] for field in
            ("source_years", "relationship_vintages", "validity_windows", "temporal_evidence_note")
            if field in rows[0]
        }
        for row in rows:
            row["edition_evidence_ref"] = ref
            for field in shared[ref]:
                row.pop(field, None)
    return shared


def _filter_overlap_slivers(edges: list[dict[str, Any]], canonical: str, minimum: float) -> list[dict[str, Any]]:
    """Keep hierarchy and unmeasured edges; filter measured overlaps by queried-place share."""
    if minimum <= 0:
        return edges
    kept = []
    for edge in edges:
        declared = edge.get("relationship_type") or edge.get("relationship")
        if declared not in {"spatial_overlap", "overlap"} and (declared is not None or edge.get("intersection_area") is None):
            kept.append(edge)
            continue
        subject_is_source = str(edge.get("source_loc_id") or "").upper() == canonical
        share = edge.get("source_area_share" if subject_is_source else "target_area_share")
        if share is None or float(share) >= minimum:
            kept.append(edge)
    return kept


def _connection_priority(edge: dict[str, Any], canonical: str, prioritize_overlays: bool = False) -> tuple[Any, ...]:
    """Put hierarchy first, then rank measured overlaps by queried-place share."""
    kind = str(edge.get("relationship_type") or edge.get("relationship") or "")
    outgoing = str(edge.get("source_loc_id") or "").upper() == canonical
    other = str(edge.get("target_loc_id") if outgoing else edge.get("source_loc_id") or "")
    if kind == "strict_parent":
        return (0 if outgoing else 2, 0.0, other)
    if kind in {"spatial_overlap", "overlap"} or edge.get("intersection_area") is not None:
        key = "source_area_share" if outgoing else "target_area_share"
        try:
            share = float(edge.get(key))
        except (TypeError, ValueError):
            share = -1.0
        family = edge.get("target_family" if outgoing else "source_family")
        deep_admin = prioritize_overlays and bool(re.fullmatch(r"admin_[3-9]\d*", str(family or "")))
        return (3 if deep_admin else 1, -share, other)
    return (4, 0.0, other)


def _edge_in_connection_group(edge: dict[str, Any], canonical: str, group: str) -> bool:
    if group == "all":
        return True
    kind = str(edge.get("relationship_type") or edge.get("relationship") or "")
    outgoing = str(edge.get("source_loc_id") or "").upper() == canonical
    if kind == "strict_parent" or (kind == "official_membership" and edge.get("source_anchor")):
        return group == ("parent" if outgoing else "children")
    return group == "overlaps" and (kind in {"spatial_overlap", "overlap"}
                                    or edge.get("intersection_area") is not None)


def _marine_info_items(loc_ids: list[str], connection_offset: int = 0,
                       connection_group: str = "all") -> dict[str, dict[str, Any]]:
    """Read the selected Marine release's small Reference tables by exact ID."""
    from .geometry_predicate_query import read_rows_by_ids
    from .marine_geometry import _active_domain_paths
    from ..duckdb_helpers import parquet_available

    domain = _active_domain_paths() or {}
    identity_path = domain.get("reference_identities")
    relationship_path = domain.get("reference_relationships")
    if (identity_path is None or relationship_path is None
            or not parquet_available(identity_path) or not parquet_available(relationship_path)):
        return {value: _route_error(value, "selected Marine Reference release is unavailable") for value in loc_ids}
    try:
        identities_df = read_rows_by_ids(
            identity_path, loc_ids, id_column="loc_id", columns=["name", "family", "subtype", "level"]
        )
        outgoing_df = read_rows_by_ids(
            relationship_path, loc_ids, id_column="source_loc_id",
            columns=["target_loc_id", "relationship", "basis"],
        )
        incoming_df = read_rows_by_ids(
            relationship_path, loc_ids, id_column="target_loc_id",
            columns=["source_loc_id", "relationship", "basis"],
        )
    except Exception as exc:
        return {value: _route_error(value, f"selected Marine Reference could not be read: {type(exc).__name__}")
                for value in loc_ids}
    by_id = {str(row["loc_id"]).upper(): row for row in identities_df.to_dict("records")}
    connections: dict[str, list[dict[str, Any]]] = {value: [] for value in loc_ids}
    for frame, key, other, direction in (
        (outgoing_df, "source_loc_id", "target_loc_id", "outgoing"),
        (incoming_df, "target_loc_id", "source_loc_id", "incoming"),
    ):
        for row in frame.to_dict("records"):
            source = str(row.get(key) or "").upper()
            if source in connections:
                connections[source].append({
                    "loc_id": row.get(other), "family": None, "direction": direction,
                    "relationship_type": row.get("relationship"),
                    "relationship_subtype": None, "relationship_id": None,
                    "relationship_vintage": None,
                })
    results = {}
    for value in loc_ids:
        identity = by_id.get(value)
        if identity is None:
            results[value] = {"loc_id": value, "error": {
                "code": "not_found", "message": "loc_id has no identity in the selected Marine Reference release"}}
            continue
        edges = connections[value]
        if connection_group != "all":
            edges = [edge for edge in edges if (
                connection_group == "parent" and edge.get("direction") == "outgoing"
                and edge.get("relationship_type") in {"within", "strict_parent"}
                or connection_group == "children" and edge.get("direction") == "incoming"
                and edge.get("relationship_type") in {"within", "strict_parent"}
                or connection_group == "overlaps" and edge.get("relationship_type")
                not in {"within", "strict_parent"}
            )]
        from .marine_name_presentation import present_marine_name
        family = public_geometry_family_id(identity.get("family"), identity.get("subtype"))
        name, source_name = present_marine_name(identity.get("name"), family)
        results[value] = {
            "loc_id": value, "name": name,
            **({"source_name": source_name} if source_name is not None else {}),
            "family": family,
            "admin_level": None, "parent_id": None, "connections": edges[connection_offset:connection_offset + CONNECTION_LIMIT],
            "connection_count": len(edges[connection_offset:connection_offset + CONNECTION_LIMIT]),
            "connection_limit": CONNECTION_LIMIT, "connection_offset": connection_offset,
            "connection_group": connection_group,
            "next_connection_offset": connection_offset + CONNECTION_LIMIT if len(edges) > connection_offset + CONNECTION_LIMIT else None,
            "has_more": len(edges) > connection_offset + CONNECTION_LIMIT,
        }
    return results


def _official_anchors(catalog, rows):
    """Read reviewed membership from the selected bank, never infer it from ID prefixes."""
    from .geometry_predicate_query import read_rows_by_ids
    from .selected_discovery import selected_discovery
    from .selected_family_query import selected_family_point_route

    groups = {}
    for row in rows:
        loc = row.get("loc_id")
        family = row.get("geography_family") or row.get("family")
        if loc and family and not row.get("parent_loc_id") and not row.get("parent_id"):
            groups.setdefault((loc.split("-", 1)[0], family), []).append(loc)
    anchors = {}
    for (country, family), ids in groups.items():
        rule = selected_discovery(catalog, country).get("official_anchors", {}).get(family)
        if not rule:
            continue
        route = selected_family_point_route(country, family)
        if not route or route.embedded_current_source != rule["source_release"]:
            continue
        result = read_rows_by_ids(route.index, ids, id_column="loc_id",
                                  columns=["source_release", "anchor_loc_id"])
        for row in result.to_dict("records"):
            anchor = row["anchor_loc_id"]
            if (row["source_release"] == rule["source_release"] and isinstance(anchor, str)
                    and anchor.startswith(country + "-") and anchor.count("-") == rule["level"]):
                anchors[row["loc_id"]] = (anchor, f"admin_{rule['level']}", rule["source_release"])
    return anchors


def graph_info_items(loc_ids: list[str], *, connection_offset: int = 0,
                     min_overlap_share: float = 0.0,
                     connection_group: str = "all",
                     connection_family: str | None = None,
                     as_of: date | None = None) -> list[dict[str, Any]]:
    """Return selected-graph records without catalog, shape, or adapter reads."""
    if not isinstance(connection_offset, int) or not 0 <= connection_offset <= MAX_CONNECTION_OFFSET:
        raise ValueError("connection_offset is outside the supported range")
    if isinstance(min_overlap_share, bool) or not isinstance(min_overlap_share, (int, float)) or not 0 <= min_overlap_share <= 1:
        raise ValueError("min_overlap_share must be a number from 0 to 1")
    if connection_group not in {"all", "parent", "children", "overlaps"}:
        raise ValueError("connection_group must be all, parent, children, or overlaps")
    requested = [value.strip().upper() for value in loc_ids]
    unique = list(dict.fromkeys(requested))
    from .marine_geometry import is_marine_loc_id

    from .geometry_catalog import load_geometry_catalog
    from .reference_graph import marine_reference_graph_root
    catalog = load_geometry_catalog()
    selected_marine = next((row for row in catalog.get("domain_profiles") or []
                            if isinstance(row, dict) and row.get("release_unit_id") == "MARINE"), {})
    marine_1_1 = ((selected_marine.get("active_release") or {}).get("release_version") == "1.1.0"
                  and marine_reference_graph_root() is not None)
    marine_ids = [] if marine_1_1 else [value for value in unique if is_marine_loc_id(value)]
    if marine_ids:
        marine = (_marine_info_items(marine_ids, connection_offset, connection_group)
                  if connection_family is None else {
                      value: _route_error(value, "the legacy Marine relationship layout has no indexed family filter")
                      for value in marine_ids
                  })
        country_ids = [value for value in requested if value not in marine]
        if not country_ids:
            return [marine[value] for value in requested]
        country = graph_info_items(country_ids, connection_offset=connection_offset, min_overlap_share=min_overlap_share,
                                   connection_group=connection_group, connection_family=connection_family, as_of=as_of)
        by_country = iter(country)
        return [marine[value] if value in marine else next(by_country) for value in requested]
    # Each country's index answers for its own IDs, so a country without a
    # current index fails alone instead of failing the whole batch.
    aliases: dict[str, list[dict[str, Any]]] = {}
    errors: dict[str, dict[str, Any]] = {}
    by_country: dict[str, list[str]] = {}
    for value in unique:
        by_country.setdefault(value.split("-", 1)[0], []).append(value)
    for values in by_country.values():
        try:
            found = indexed_public_alias_candidates(values)
        except ReferenceRouteUnavailable as exc:
            errors.update({value: _route_error(value, str(exc)) for value in values})
            continue
        except Exception as exc:
            message = f"preferred-public alias index could not be read: {type(exc).__name__}"
            errors.update({value: _route_error(value, message) for value in values})
            continue
        if found is None:
            errors.update({value: _route_error(value, "preferred-public alias index is absent or stale") for value in values})
            continue
        aliases.update(found)

    canonical_by_requested: dict[str, str] = {}
    for value in unique:
        if value in errors:
            continue
        targets = sorted({str(row.get("loc_id") or "").strip().upper() for row in aliases.get(value) or [] if row.get("loc_id")})
        if len(targets) > 1:
            errors[value] = {
                "requested_loc_id": value,
                "canonical_loc_id": None,
                "candidate_loc_ids": targets,
                "error": {"code": "ambiguous_public_loc_id", "message": "public loc_id resolves to more than one graph identity"},
            }
        else:
            canonical_by_requested[value] = targets[0] if targets else value

    canonical_ids = list(dict.fromkeys(canonical_by_requested.values()))
    try:
        rows = identities(canonical_ids, require_route=True, include_scope=True) if canonical_ids else []
        anchors = _official_anchors(catalog, rows) if not as_of else {}
    except ReferenceRouteUnavailable as exc:
        return [errors.get(value) or _route_error(value, str(exc)) for value in requested]
    except Exception as exc:
        message = f"selected identities could not be read: {type(exc).__name__}"
        return [errors.get(value) or _route_error(value, message) for value in requested]
    by_id = {str(row.get("loc_id") or "").upper(): row for row in rows}
    family_maps = {scope: _connection_family_map(catalog, scope)
                   for scope in {value.split("-", 1)[0] for value in canonical_ids}}
    prepared: dict[str, dict[str, Any]] = {}
    for canonical in canonical_ids:
        identity = by_id.get(canonical)
        if identity is None:
            prepared[canonical] = {
                "loc_id": canonical,
                "error": {"code": "not_found", "message": "loc_id has no identity in the selected reference graph"},
            }
            continue
        family = identity.get("geography_family") or identity.get("family")
        family_map = family_maps[canonical.split("-", 1)[0]]
        parent_id = identity.get("parent_loc_id") or identity.get("parent_id")
        membership = anchors.get(canonical)
        if membership:
            parent_id = membership[0]
        from .detail_temporal_mcp import confirmed_historical_start, coverage as temporal_detail_coverage

        detail_level = identity.get("admin_level") if identity.get("admin_level") is not None else family
        source_year_coverage = temporal_detail_coverage(canonical, detail_level, valid_to=identity.get("valid_to"))
        valid_from = confirmed_historical_start(canonical, detail_level, valid_from=identity.get("valid_from"),
                                                valid_to=identity.get("valid_to"), source_coverage=source_year_coverage)
        historical_parent = HISTORICAL_USA_PARENT_KEYS.get(family)
        prioritize_overlays = family in SIDECHAIN_FAMILIES and connection_group == "all"
        try:
            lifecycle = lifecycle_info(canonical, as_of=as_of, report_absence=True) if (
                str(family or "").startswith("admin_") or family == "administrative"
                or (canonical.startswith("USA-") and identity.get("admin_level") in (2, 3))
            ) else {}
            if as_of:
                history = lifecycle.get("identity_history") or {}
                start = history.get("code_active_from") or valid_from
                end = history.get("code_active_to_exclusive") or identity.get("valid_to")
                first = history.get("first_observed_year")
                if ((start and as_of.isoformat() < str(start)[:10])
                        or (end and as_of.isoformat() >= str(end)[:10])
                        or (first and as_of.year < int(first))):
                    prepared[canonical] = {"loc_id": canonical, "error": {
                        "code": "not_found",
                        "message": "This identity is inactive or unconfirmed on the requested date. "
                                   "No current relationships were substituted."}}
                    continue
            if lifecycle.get("observed_period_absent"):
                prepared[canonical] = {"loc_id": canonical, "error": {
                    "code": "not_found", "message": "No observation for this code in the requested year"}}
                continue
        except ReferenceRouteUnavailable as exc:
            prepared[canonical] = _route_error(canonical, str(exc))
            continue
        except Exception as exc:
            prepared[canonical] = _route_error(canonical, f"lifecycle evidence could not be read: {type(exc).__name__}")
            continue
        connection_identities = {}
        try:
            # Annual parent edges collapse to one connection. Read a modest
            # cushion up front so a common temporal place does not repeat the
            # same remote partition scan for each doubled limit.
            raw_limit = max(connection_offset + CONNECTION_LIMIT + 1,
                            1024 if connection_group == "overlaps" or prioritize_overlays else 256)
            relationship_route = (
                {"counterpart_families": {connection_family, *(
                    native for native, public in family_map.items() if public == connection_family
                )}}
                if connection_family else {}
            )
            if str(family or "").startswith("admin_") and connection_group in {"parent", "children"}:
                relationship_route.update(strict_parent_only=True,
                                          direction="outgoing" if connection_group == "parent" else "incoming")
            while True:
                raw_edges = relationships_for_loc_id(canonical, limit=raw_limit, stable_order=True,
                                                    **relationship_route)
                selected_edges = _select_connection_editions(
                    raw_edges, canonical, identity, family_map, as_of, connection_identities,
                )
                edges = _collapse_seasonal_time_zone_edges(
                    _filter_overlap_slivers(_collapse_temporal_parent_edges(selected_edges), canonical, min_overlap_share),
                    canonical,
                )
                edges = _collapse_matching_overlap_editions(edges)
                if (historical_parent and identity.get("valid_to")
                        and parent_id == canonical.rsplit("-", 1)[0]
                        and re.fullmatch(historical_parent[1], str(parent_id))
                        and connection_group in {"all", "parent"}
                        and not any(edge.get("relationship_type") == "strict_parent"
                                    and edge.get("source_loc_id") == canonical
                                    and edge.get("target_loc_id") == parent_id for edge in edges)):
                    edges.append({"source_loc_id": canonical, "target_loc_id": parent_id,
                                  "source_family": family, "target_family": historical_parent[0],
                                  "relationship_type": "strict_parent", "authority": "selected_graph_identity",
                                  "valid_from": valid_from, "valid_to": identity.get("valid_to")})
                if membership and connection_group in {"all", "parent"}:
                    edges.append({"source_loc_id": canonical, "target_loc_id": parent_id,
                                  "source_family": family, "target_family": membership[1],
                                  "relationship_type": "official_membership", "source_anchor": True, "authority": membership[2]})
                if connection_family:
                    edges = [
                        edge for edge in edges
                        if (
                            edge.get("target_family" if edge.get("source_loc_id") == canonical else "source_family")
                            == connection_family
                            or family_map.get(
                                edge.get("target_family" if edge.get("source_loc_id") == canonical else "source_family")
                            ) == connection_family
                        )
                    ]
                contained_in = (
                    _measured_admin_containment(edges, canonical, family_map)
                    if family and family != "administrative" and not str(family).startswith("admin_") else []
                )
                edges = [edge for edge in edges if _edge_in_connection_group(edge, canonical, connection_group)]
                # Ranking a prefix would hide a stronger overlap on a later page.
                # Read to completion for ranked overlaps; other groups retain
                # bounded prefix paging for large parent/child graphs.
                complete = len(raw_edges) < raw_limit
                if complete or raw_limit >= 50000 or (
                    connection_group != "overlaps" and not prioritize_overlays
                    and len(edges) >= connection_offset + CONNECTION_LIMIT + 1
                ):
                    break
                raw_limit = min(max(raw_limit * 2, raw_limit + CONNECTION_LIMIT), 50000)
        except Exception as exc:
            detail = str(exc)
            message = (
                "selected relationship partition lacks graph edge columns; graph release/index needs repair"
                if any(f'Referenced column "{column}" not found' in detail for column in ("source_loc_id", "target_loc_id"))
                else f"direct relationships could not be read: {type(exc).__name__}"
            )
            prepared[canonical] = _route_error(canonical, message)
            continue
        # A ranked prefix would shift later pages, so sort only complete reads.
        if complete:
            edges.sort(key=lambda edge: _connection_priority(edge, canonical, prioritize_overlays))
        connections = [_connection(edge, canonical, family_map)
                       for edge in edges[connection_offset:connection_offset + CONNECTION_LIMIT]]
        _attach_overlap_identity_metadata(connections, connection_identities)
        if as_of:
            for connection in connections:
                if connection.get("overlap_evidence"):
                    connection["measurement_date_status"] = (
                        "selected_admin_source_edition" if connection.get("relationship_subtype") == EDITION_SCOPED_OVERLAP
                        else "source_edition_only"
                    )
        shared_child_evidence = _share_repeated_child_edition_evidence(connections)
        from .marine_name_presentation import present_marine_name
        from .geometry_catalog import electoral_identity_metadata

        name, source_name = present_marine_name(
            (lifecycle.get("identity_history") or {}).get("observed_name") or identity.get("name"),
            family if canonical.startswith("MARINE-") or is_marine_loc_id(canonical) else "")
        prepared[canonical] = {
            "loc_id": canonical,
            **lifecycle,
            **({"source_year_coverage": source_year_coverage} if source_year_coverage else {}),
            "name": name,
            **({"source_name": source_name} if source_name is not None else {}),
            "family": public_geometry_family_id(family_map.get(family, family), identity.get("subtype")),
            **({"source_family": identity["family"]} if identity.get("family") else {}),
            **({"source_loc_id": identity["source_loc_id"]} if identity.get("source_loc_id") else {}),
            **electoral_identity_metadata(identity),
            "admin_level": identity.get("admin_level"),
            **({"graph_scope": identity["graph_scope"]} if identity.get("graph_scope") in {"global", "marine"} else {}),
            **({"source_vintage": identity["source_vintage"]} if identity.get("source_vintage") else {}),
            "parent_id": parent_id,
            **({"parent_basis": "official_membership"} if membership else {}),
            **({"sibling_anchor_loc_id": identity["sibling_anchor_loc_id"],
                "sibling_level": identity.get("sibling_level")} if identity.get("sibling_anchor_loc_id") else {}),
            **({"contained_in": contained_in} if contained_in else {}),
            "valid_from": valid_from,
            "valid_to": identity.get("valid_to"),
            **({"connections_as_of": as_of.isoformat()} if as_of else {}),
            "connections": connections,
            **({"connection_edition_evidence": shared_child_evidence} if shared_child_evidence else {}),
            "connection_count": len(connections),
            "connection_limit": CONNECTION_LIMIT,
            "connection_offset": connection_offset,
            "connection_group": connection_group,
            **({"connection_family": connection_family} if connection_family else {}),
            "connection_order": ("queried_place_overlap_share_desc" if complete and connection_group == "overlaps"
                                 else "hierarchy_then_overlays_before_deep_admin" if complete and prioritize_overlays
                                 else "hierarchy_then_overlap_share_desc" if complete
                                 else "graph_index_prefix"),
            **({"min_overlap_share": min_overlap_share, "overlap_filter_basis": "share_of_queried_place",
                "unmeasured_overlaps_retained": True} if min_overlap_share > 0 else {}),
            "next_connection_offset": connection_offset + CONNECTION_LIMIT if len(edges) > connection_offset + CONNECTION_LIMIT else None,
            "has_more": len(edges) > connection_offset + CONNECTION_LIMIT,
        }

    results = []
    for value in requested:
        if value in errors:
            results.append(errors[value])
            continue
        canonical = canonical_by_requested[value]
        result = dict(prepared[canonical])
        if canonical != value:
            result["requested_loc_id"] = value
            result["resolved_from_public_alias"] = True
            if result.get("error", {}).get("code") == "not_found":
                result["error"] = {"code": "invalid_public_loc_id_target", "message": "public alias target has no selected graph identity"}
        results.append(result)
    return results


def _route_error(loc_id: str, message: str) -> dict[str, Any]:
    alias_index_issue = "alias index" in message.lower() and any(
        word in message.lower() for word in ("unavailable", "absent", "stale")
    )
    return {"loc_id": loc_id, "error": {"code": "reference_route_unavailable", "message": message,
            "retryable": alias_index_issue, **({"retry_after": 2} if alias_index_issue else {})}}
