"""Hosted discovery adapters. No provider fetches or observation scans during discovery."""
from math import isfinite

from contracts.mcp_catalog_directory import delivery, directory
from mapmover.mcp_facade_catalog import hosted_pack_access


def related_area_overview(rows, args, access, level):
    """Read one filtered graph page and share pack metadata across up to six areas."""
    from .external_reference_adapters import ExternalReferenceUnavailable, administrative_loc_id_aliases
    from .loc_id_graph_info import graph_info_items
    from .reference_graph import ReferenceRouteUnavailable

    loc_id = args["loc_id"].upper()
    family = f"admin_{level}"
    result = {"geographic_level": level, "areas": [], "pack_examples": [],
              "status_scope": "Measured geographic overlaps only. Pack examples are possible joins."}
    try:
        page = graph_info_items([loc_id], connection_group="overlaps", connection_family=family)[0]
    except ReferenceRouteUnavailable:
        return {**result, "status": "unavailable"}
    if page.get("error"):
        return {**result, "status": "unavailable", "error_code": page["error"].get("code")}

    seen = set()
    areas = result["areas"]
    edges = page.get("connections") or []
    for edge in edges:
        other = edge.get("loc_id")
        share = edge.get("share_of_queried_place")
        if (not other or other in seen or other == loc_id or other[:3] != loc_id[:3]
                or edge.get("relationship_kind") != "overlaps" or not edge.get("overlap_evidence")
                or edge.get("admin_level") != level or not edge.get("name")
                or not isinstance(share, (int, float)) or not isfinite(share) or not 0 < share <= 1.000000001):
            continue
        seen.add(other)
        if len(areas) == 6:
            break
        reverse = "target_area_share" if edge.get("direction") == "outgoing" else "source_area_share"
        areas.append({"loc_id": other, "name": edge["name"],
                      "share_of_queried_place": min(share, 1.0),
                      "share_of_related_area": edge["overlap_evidence"].get(reverse),
                      "relationship_id": edge.get("relationship_id"),
                      "relationship_vintage": edge.get("relationship_vintage")})
    result["status"] = ("partial" if page.get("has_more") or len(edges) > len(areas)
                        else "matched" if areas else "no_recorded_overlap")
    if not areas:
        return result

    aliases = {}
    if level in (1, 2):
        try:
            aliases = administrative_loc_id_aliases([area["loc_id"] for area in areas])
        except ExternalReferenceUnavailable:
            result["alias_status"] = "unavailable"
    examples = {}
    for area in areas:
        other = area["loc_id"]
        location = {"loc_id": other, "admin_level": level, "alias": aliases.get(other)}
        if result.get("alias_status"):
            location["alias_status"] = result["alias_status"]
        overview = directory(rows, {**args, "loc_id": other, "geographic_level": level}, access, location)
        area["coverage_status"] = overview["coverage_status"]
        area["joinable_candidate_count"] = overview["joinable_candidate_count"]
        area["example_joins"] = []
        for pack in overview["packs"][:3]:
            pid = pack["pack_id"]
            area["example_joins"].append({"pack_id": pid, **pack["join"]})
            examples.setdefault(pid, {k: v for k, v in pack.items() if k != "join"})
    result["pack_examples"] = list(examples.values())
    return result


def catalog_location(loc_id):
    from mapmover.runtime.external_reference_adapters import ExternalReferenceUnavailable, administrative_loc_id_aliases
    from mapmover.runtime.reference_graph import identity

    loc_id = loc_id.upper()
    record = identity(loc_id)
    if not record:
        return None
    level = record.get("admin_level")
    location = {"loc_id": loc_id, "admin_level": int(level) if level is not None else None}
    if level is not None:
        from .geometry_catalog import administrative_level_label
        location["admin_level_label"] = administrative_level_label(loc_id[:3], int(level))
    for key in ("name", "family"):
        if record.get(key):
            location[key] = record[key]
    if location["admin_level"] in (1, 2):
        try:
            alias = administrative_loc_id_aliases([loc_id]).get(loc_id)
        except ExternalReferenceUnavailable:
            location["alias_status"] = "unavailable"
            alias = None
        if alias:
            location["alias"] = alias
    return location


def endpoint_limits(limits, facade):
    """Keep the provider budget distinct from the selected get_data schema."""
    from mapmover.mcp_facade_catalog import _facade_tools
    cap = next((tool["inputSchema"]["properties"]["limit"]["maximum"]
                for tool in _facade_tools(facade) if tool["name"] == "get_data"), None)
    runtime = limits.get("runtime_max_rows", limits.get("max_rows"))
    if runtime is None:
        return limits
    return {**limits, "runtime_max_rows": runtime, "endpoint_max_rows": cap,
            "effective_max_rows": min(runtime, cap) if runtime and cap else None}


def remote_bridges(rows, *, has_data_tools, facade=None):
    for row in rows:
        if delivery(row) != "remote":
            continue
        pack = directory([row], {}, hosted_pack_access)["packs"][0]
        yield {
            "type": "remote_data", "system": row["pack_id"], "bridge_id": row["pack_id"],
            "pack_id": row["pack_id"], "label": pack["name"], "provider": row.get("provider"),
            "purpose": pack["description"] or pack["recommended_use"],
            "geographic_coverage": pack.get("geographic_coverage") or pack["coverage"],
            "geographic_levels": pack["geographic_levels"], "temporal_coverage": pack["temporal_coverage"],
            "source_release": row.get("source_release"), "pack_version": row.get("pack_version"),
            "execution_type": pack["execution_type"],
            "execution_status": row.get("runtime_status") or "admitted",
            "hosted_access": pack["hosted_access"], "execution_tool": "get_data",
            "remote_limits": endpoint_limits(pack["remote_limits"], facade if has_data_tools else "data"),
            "next_step": {"tool": "get_pack", "arguments": {"pack_id": row["pack_id"]},
                          **({} if has_data_tools else {"endpoint": "/mcp/data"})},
        }
