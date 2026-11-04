from __future__ import annotations

from typing import Optional

import pandas as pd

from ..runtime.geography_reference import canonicalize_loc_id, derive_eurostat_geo_level

_BASE_GEOMETRY_CACHE: dict[str, pd.DataFrame | None] = {}


def infer_admin_level_from_loc_id(loc_id: str | None) -> int | None:
    """Infer canonical admin level from a runtime loc_id."""
    value = str(loc_id or "").strip()
    if not value:
        return None

    euro_level = derive_eurostat_geo_level(value)
    if euro_level:
        try:
            return int(euro_level.split("_", 1)[1])
        except Exception:
            return None

    if "-" not in value:
        return 0 if len(value) == 3 and value.isupper() else None
    return len(value.split("-")) - 1


def get_parent_loc_id(loc_id: str) -> Optional[str]:
    """Return the canonical parent loc_id for an admin-spine location."""
    canonical = canonicalize_loc_id(loc_id)
    admin_level = infer_admin_level_from_loc_id(canonical)
    if admin_level is None or admin_level <= 0:
        return None

    euro_level = derive_eurostat_geo_level(canonical)
    if euro_level:
        iso3, nuts_code = canonical.split("-", 1)
        parent_nuts = nuts_code[:-1]
        if len(parent_nuts) == 2:
            return iso3
        return f"{iso3}-{parent_nuts}" if parent_nuts else iso3

    if "-" not in canonical:
        return None
    return canonical.rsplit("-", 1)[0]


