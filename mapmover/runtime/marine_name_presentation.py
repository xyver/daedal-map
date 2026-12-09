"""Display Marine water-body names without changing source identity strings."""

from __future__ import annotations

import re
from typing import Any


_LOWERCASE_CONNECTORS = {"and", "at", "by", "for", "in", "of", "on", "the", "to"}


def selected_water_body_names(catalog: dict[str, Any], value: str) -> list[dict[str, Any]]:
    """Match water names in the selected Marine spine's complete node roster."""
    def key(name: str) -> str:
        return re.sub(r"[^\w]+", " ", name.casefold()).strip()

    query = key(value)
    profile = next((row for row in catalog.get("domain_profiles") or []
                    if row.get("release_unit_id") == "MARINE" and row.get("release_status")
                    in {"published", "approved_for_publication"}), {})
    spine = profile.get("spine_coverage") or {}
    if not query or not spine.get("graph_manifest_sha256") or spine.get("spine_family_id") != "water_body":
        return []
    return [{"loc_id": row["loc_id"], "name": present_marine_name(row["name"], "water_body")[0],
             "family": "water_body", "parent_loc_id": row.get("parent_loc_id"), "level": row.get("level")}
            for row in spine.get("nodes") or [] if row.get("loc_id") and row.get("name")
            and key(row["name"]) == query]


def present_marine_name(name: Any, family: str) -> tuple[Any, str | None]:
    """Return a readable name and the original when an uppercase name changes."""
    if family != "water_body" or not isinstance(name, str):
        return name, None
    letters = [character for character in name if character.isalpha()]
    if not letters or not all(character.isupper() for character in letters):
        return name, None
    words = name.title().split(" ")
    display = " ".join(
        word.lower() if position and word.lower() in _LOWERCASE_CONNECTORS else word
        for position, word in enumerate(words)
    )
    return (display, name) if display != name else (name, None)
