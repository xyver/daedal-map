"""Compatibility data for immutable releases that predate embedded publication metadata."""
from functools import lru_cache
import json
from pathlib import Path


@lru_cache(maxsize=1)
def _facts():
    path = Path(__file__).with_name("legacy_geometry_facts.json")
    return json.loads(path.read_bytes()) if path.is_file() else {}


def legacy_fact(section, digest):
    return _facts().get(section, {}).get(digest) if digest else None


def selected_description(profile):
    description = profile.get("description") or legacy_fact("descriptions", profile.get("query_layout_manifest_sha256"))
    if description:
        return description
    levels = (profile.get("spine_coverage") or {}).get("admin_hierarchy_levels") or []
    if not levels:
        return None
    terminal = max(levels, key=lambda item: item["admin_level"])
    name = (profile.get("admin_level_names") or {}).get("admin_" + str(terminal["admin_level"]))
    text = f"{profile.get('label') or profile['country_code']} has {len(levels)} administrative levels"
    text += f" through {name}." if name else "."
    gaps = sum(item["node_count"] - item["shape_count"] for item in levels
               if type(item.get("node_count")) is int and type(item.get("shape_count")) is int)
    if gaps:
        text += f" {gaps:,} hierarchy records lack polygons."
    return text
