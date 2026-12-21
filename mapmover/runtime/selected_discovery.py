"""Reviewed projections for released banks without dedicated discovery indexes."""

import re

from ..foundation_helpers import load_reference_json


def selected_discovery(catalog: dict, country: str) -> dict:
    config = (load_reference_json("selected_discovery.json") or {}).get(country)
    if not config:
        return {}
    profile = next((p for p in catalog.get("country_profiles", [])
                    if p.get("country_code") == country), {})
    if (profile.get("release_status") not in {"published", "approved_for_publication"}
            or not profile.get("release_id") or not profile.get("release_manifest_sha256")
            or any(profile.get(k) != config.get(k) for k in ("release_id", "release_manifest_sha256"))):
        return {}
    return config


def present_admin_row(row: dict, config: dict) -> None:
    """Preserve the release key and raw spelling alongside public names and codes."""
    name = row.get("name")
    if config.get("title_case") and name and name.isupper() and name not in config.get("keep_uppercase", []):
        row.setdefault("source_name", name)
        row["name"] = name.title()
    code = config.get("municipality_code")
    if code and row.get("admin_level") == code["level"]:
        parts = re.fullmatch(code["pattern"], row.get("loc_id") or "")
        if parts:
            value = "".join(parts.groups(""))
            if len(value) == 8:
                row.update(municipality_code=value, municipality_code_system=code["system"])


def present_admin_stack(stack: list[dict], config: dict) -> list[dict]:
    shown = []
    skipped = {}
    for row in stack:
        level = row.get("admin_level")
        if (level in config.get("virtual_levels", []) and row.get("name") == f"Unspecified Admin{level} hierarchy"
                and str(row.get("loc_id")).endswith(f"-NULL{level}") and not row.get("geometry_hash")
                and row is not stack[-1]):
            skipped[row["loc_id"]] = row.get("parent_id")
            continue
        if row.get("parent_id") in skipped:
            row["source_parent_loc_id"] = row["parent_id"]
            row["parent_id"] = skipped[row["parent_id"]]
            row["parent_link_status"] = "virtual_level_omitted"
        present_admin_row(row, config)
        shown.append(row)
    return shown


def point_notices(config, point, stack):
    """Limit publisher-specific context to its selected scope and vicinity."""
    hits = {row.get("loc_id") for row in stack}
    notices = []
    for item in config.get("point_notices", []):
        if item["loc_id"] not in hits:
            continue
        if "bounds" in item:
            west, south, east, north = item["bounds"]
            if not (west <= point["lon"] <= east and south <= point["lat"] <= north):
                continue
        notices.append({key: item[key] for key in ("code", "message", "loc_id")})
    return notices
