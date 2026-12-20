"""Hosted discovery adapters. No provider fetches or row scans during discovery."""
from contracts.mcp_catalog_directory import delivery, directory
from mapmover.mcp_facade_catalog import hosted_pack_access


def catalog_location(loc_id):
    from mapmover.runtime.external_reference_adapters import ExternalReferenceUnavailable, administrative_loc_id_aliases
    from mapmover.runtime.reference_graph import identity

    loc_id = loc_id.upper()
    record = identity(loc_id)
    if not record:
        return None
    level = record.get("admin_level")
    location = {"loc_id": loc_id, "admin_level": int(level) if level is not None else None}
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
