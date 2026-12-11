"""Read measured relationships between the published Global and country Admin 2 spines."""

from __future__ import annotations

from functools import lru_cache
import re
import time

from mapmover.duckdb_helpers import run_df
from mapmover.runtime.external_reference_adapters import administrative_loc_id_aliases
from mapmover.runtime.global_admin_spine_policy import global_admin_display_name
from mapmover.runtime.published_artifacts import artifact_ref, read_artifact_json


CONNECTION_FAMILY = "global_country_admin"
ARTIFACT_ROOT = "geometry/global/crosswalks/country_admin2"
PAGE_SIZE = 50


@lru_cache(maxsize=2)
def _selector(minute: int) -> dict:
    value = read_artifact_json(f"{ARTIFACT_ROOT}/index.json")
    if value.get("schema_version") != 1 or not isinstance(value.get("countries"), dict):
        raise ValueError("The Global-to-country relationship selector has an unsupported schema")
    return value


def _error(loc_id: str, code: str, message: str) -> dict:
    return {"loc_id": loc_id, "error": {"code": code, "message": message}}


def lookup(loc_ids: list[str], *, offset: int = 0, minimum_share: float = 0.0) -> list[dict]:
    """Query the requested endpoints and preserve area shares in both directions."""
    try:
        selector = _selector(int(time.monotonic() // 60))
        aliases = administrative_loc_id_aliases(loc_ids)
    except Exception:
        return [_error(loc_id, "crosswalk_unavailable", "The published Global-to-country crosswalk could not be read.")
                for loc_id in loc_ids]
    partitions = selector["countries"]
    by_country = {}
    for loc_id in loc_ids:
        country = loc_id.split("-", 1)[0]
        by_country.setdefault(country, []).append(loc_id)
    tables = {}
    for country, ids in by_country.items():
        record = partitions.get(country)
        if not isinstance(record, dict) or not re.fullmatch(r"[A-Z]{3}", country):
            continue
        digest = record.get("sha256")
        if (not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)
                or record.get("path") != f"{ARTIFACT_ROOT}/objects/{digest}/{country}.parquet"):
            continue
        try:
            path = artifact_ref(record["path"]).uri
            tables[country] = run_df(
                """SELECT * FROM read_parquet(?) WHERE
                   source_loc_id IN (SELECT unnest(?)) OR target_loc_id IN (SELECT unnest(?))""",
                [path, ids, ids],
            ).to_dict("records")
        except Exception:
            tables[country] = None

    results = []
    for loc_id in loc_ids:
        country = loc_id.split("-", 1)[0]
        if country not in tables:
            results.append(_error(loc_id, "crosswalk_scope_unavailable", "Measured Global-to-country Admin 2 relationships are not published for this scope."))
            continue
        rows = tables[country]
        if rows is None:
            results.append(_error(loc_id, "crosswalk_unavailable", "The selected country crosswalk could not be read."))
            continue
        record = partitions[country]
        connections = []
        for row in rows:
            global_id, country_id = row["source_loc_id"], row["target_loc_id"]
            if loc_id not in (global_id, country_id):
                continue
            using_global = loc_id == global_id
            global_share, country_share = row["source_area_share"], row["target_area_share"]
            requested_share, related_share = (global_share, country_share) if using_global else (country_share, global_share)
            if requested_share < minimum_share:
                continue
            connections.append({
                "loc_id": country_id if using_global else global_id,
                "relationship_type": "measured_overlap",
                "global_loc_id": global_id, "country_loc_id": country_id,
                "global_name": global_admin_display_name(row["source_name"]),
                "country_name": row["target_name"],
                "global_area_share": global_share, "country_area_share": country_share,
                "share_of_queried_place": requested_share, "share_of_related_place": related_share,
                "intersection_area_m2": row["intersection_area"],
            })
        connections.sort(key=lambda row: (-row["share_of_queried_place"], row["loc_id"]))
        page = connections[offset:offset + PAGE_SIZE]
        has_more = offset + len(page) < len(connections)
        results.append({"loc_id": loc_id, "connection_family": CONNECTION_FAMILY, "connection_group": "overlaps",
                        "connections": page, "connection_count": len(connections), "connection_offset": offset,
                        "connection_limit": PAGE_SIZE, "has_more": has_more,
                        "next_connection_offset": offset + PAGE_SIZE if has_more else None,
                        "exact_id_alias": aliases.get(loc_id),
                        "global_unit": record["global_unit"], "country_unit": record["country_unit"],
                        "global_geometry_release": selector["global_geometry_release"],
                        "country_geometry_release": record["country_geometry_release"],
                        "weight_basis": "equal_area_polygon_intersection", "area_crs": selector["area_crs"],
                        "guidance": "Use exact_id_alias for identity translation when present. Measured overlaps connect boundaries and may include several areas."})
    return results
