"""Published family geometry banks selected from one geometry catalog."""

from __future__ import annotations

from typing import Any


MANIFEST_FAMILY_ALIASES = {
    "map_grid": "reference_grid",
    "named_geographical_feature": "named_feature",
}



def family_artifacts(country: str, *, catalog: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """Return published bank paths grouped by canonical family."""
    grouped: dict[str, dict[str, Any]] = {}
    # Intake reads the family vocabulary before binding its isolated candidate.
    # Importing the catalog sooner would cache the desktop data root.
    if catalog is None:
        from .geometry_catalog import load_geometry_catalog
        catalog = load_geometry_catalog()
    for bank in catalog.get("geometry_banks") or []:
        if not isinstance(bank, dict):
            continue
        if str(bank.get("scope") or "").strip().upper() != country:
            continue
        hosted_access = ((bank.get("material_policy") or {}).get("hosted_access") or {})
        if (
            str(bank.get("bank_role") or "") != "graph_ready_sidechain"
            or hosted_access.get("publication_ready") is not True
            or hosted_access.get("paid_allowed") is not True
        ):
            continue
        physical_family = str(bank.get("family") or "").strip()
        family = MANIFEST_FAMILY_ALIASES.get(physical_family, physical_family)
        path = str(bank.get("geometry_path") or "").strip().replace("\\", "/")
        if not family or family.startswith("admin_") or not path.lower().endswith(".parquet"):
            continue
        card = grouped.setdefault(family, {"predicate_paths": [], "exact_paths": [], "shape_count": 0})
        if path not in card["predicate_paths"]:
            card["predicate_paths"].append(path)
        if path not in card["exact_paths"]:
            card["exact_paths"].append(path)
        try:
            card["shape_count"] += int(bank.get("row_count") or 0)
        except (TypeError, ValueError):
            pass
    return grouped
