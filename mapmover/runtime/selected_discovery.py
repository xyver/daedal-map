"""Reviewed projections for released banks without dedicated discovery indexes."""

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
