"""Select dated and measured evidence from the admitted reference graph."""

from datetime import date
from typing import Any


MINIMUM_CONTAINMENT_SHARE = 0.999
EDITION_SCOPED_OVERLAP = "edition_scoped_polygon_overlap"


def select_measured_edges(edges: list[dict[str, Any]], *, as_of: date | None = None) -> list[dict[str, Any]]:
    """Prefer exact endpoint-edition measurements to unversioned measurements of the same pair."""
    def pair(edge):
        return frozenset((edge.get("source_loc_id"), edge.get("target_loc_id")))

    def measured(edge):
        kind = edge.get("relationship_type") or edge.get("relationship") or "spatial_overlap"
        return kind in {"spatial_overlap", "overlap"} and edge.get("intersection_area") is not None

    def dated(edge):
        vintage = str(edge.get("relationship_vintage") or "")
        return vintage.count("@") == 1 and all(vintage.split("@"))

    def window(edge):
        return edge.get("valid_from") or None, edge.get("valid_to") or None

    exact = {(pair(edge), window(edge)) for edge in edges if measured(edge) and dated(edge)
             and edge.get("method") == "exact_polygon_area_overlap"}
    requested_edition = {pair(edge) for edge in edges if as_of and measured(edge) and dated(edge)
                         and edge.get("relationship_subtype") == EDITION_SCOPED_OVERLAP
                         and edge.get("method") == "exact_polygon_area_overlap" and edge_in_window(edge, as_of)}
    return [edge for edge in edges if not (
        measured(edge) and ((pair(edge), window(edge)) in exact and not dated(edge)
                            or pair(edge) in requested_edition and edge.get("relationship_subtype") != EDITION_SCOPED_OVERLAP)
    )]


def bind_electoral_window(edge: dict[str, Any], identities: dict[str, dict]) -> dict[str, Any]:
    """Limit a connection to the declared lifespan of its electoral identities."""
    endpoints = [identities.get(edge.get(f"{end}_loc_id"), {}) for end in ("source", "target")]
    elections = [node for node in endpoints if (node.get("geography_family") or node.get("family")) == "electoral_district"]
    starts = [node["valid_from"] for node in elections if node.get("valid_from")]
    ends = [node["valid_to"] for node in elections if node.get("valid_to")]
    if not starts and not ends:
        return edge
    if edge.get("valid_from"):
        starts.append(edge["valid_from"])
    if edge.get("valid_to"):
        ends.append(edge["valid_to"])
    result = dict(edge)
    result["valid_from"] = max(starts, default=None)
    result["valid_to"] = min(ends, default=None)
    result["validity_basis"] = "declared_electoral_identity_window"
    return result


def edge_in_window(edge: dict[str, Any], when: date) -> bool:
    day = when.isoformat()
    start, end = edge.get("valid_from"), edge.get("valid_to")
    return (not start or start <= day) and (not end or day < end)
