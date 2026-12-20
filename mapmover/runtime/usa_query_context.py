"""Explain US area mismatches without silently changing the query geography."""

import logging
import re

_ADMIN = re.compile(r"USA(?:-[A-Z]{2}(?:-[0-9]{3}(?:-[0-9]{6})?)?)?")
_AREA = re.compile(r"USA-[A-Z0-9_]+(?:-[A-Z0-9_.]+)+")


def non_admin_areas(ids):
    return list(dict.fromkeys(loc for loc in ids if isinstance(loc, str)
                              and _AREA.fullmatch(loc) and not _ADMIN.fullmatch(loc)))


def county_alternatives(loc_id):
    """Bound the graph read to one area. Never infer an identity from overlap."""
    from .reference_graph import relationships_for_loc_id, identities
    from ..mcp_execution import MCPExecutionCapacityError, MCPExecutionTimeoutError

    result = {"requested_loc_id": loc_id,
              "next_step": {"action": "inspect_boundary_relationships", "tool": "get_loc_id_info",
                            "arguments": {"loc_id": loc_id, "connection_family": "admin_2"}},
              "message": "Check overlapping counties before retrying. County results describe a different area."}
    candidates = {}
    try:
        edges = relationships_for_loc_id(loc_id, limit=6, counterpart_families={"admin_2"}, rank_overlap=True)
        for edge in edges:
            if edge.get("relationship_type") != "spatial_overlap":
                continue
            side = "source" if edge.get("source_loc_id") == loc_id else "target"
            other = "target" if side == "source" else "source"
            county = edge.get(other + "_loc_id") or ""
            if edge.get(side + "_loc_id") != loc_id or not re.fullmatch(r"USA-[A-Z]{2}-[0-9]{3}", county):
                continue
            share = edge.get(side + "_area_share")
            if share is None or not 0 < share <= 1.000001:
                continue
            candidates.setdefault(county, {"loc_id": county, "share_of_requested_area": min(1, share),
                                           "relationship_vintage": edge.get("relationship_vintage")})
        if candidates:
            for row in identities(list(candidates)):
                if row.get("loc_id") in candidates and row.get("name"):
                    candidates[row["loc_id"]]["name"] = row["name"]
    except (MCPExecutionCapacityError, MCPExecutionTimeoutError):
        raise
    except Exception:
        logging.getLogger(__name__).warning("US county overlap lookup unavailable", exc_info=True)
    if candidates:
        choices = sorted(candidates.values(), key=lambda x: -x["share_of_requested_area"])[:5]
        result["overlapping_counties"] = choices
        first = choices[0]
        label = first.get("name", "county") + " (" + first["loc_id"] + ")"
        result["message"] = (f"One verified overlap is {label}. To query the whole county, use "
                             f"region_ids=['{first['loc_id']}']. Area shares are not population weights. "
                             "Do not attribute county totals to the original area.")
    return result


def cejst_warning(source_id):
    if source_id in {"cejst_classification_2020", "cejst_burdens_2020"}:
        return {"code": "cejst_2020_estimate", "tract_vintage": 2020, "official": False,
                "message": "These are estimates on 2020 tract boundaries, not official CEQ designations."}
    if source_id in {"cejst_classification", "cejst_burdens"}:
        return {"code": "cejst_2010_boundaries", "tract_vintage": 2010, "official": True,
                "message": "Official CEJST results use 2010 tracts. A matching 2020 tract code can cover a "
                           "different area. Verify its boundary or use the corresponding 2020 estimate source.",
                "estimate_source_id": source_id + "_2020"}
