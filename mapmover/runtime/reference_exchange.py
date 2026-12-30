"""Internal geographic reference exchange helpers.

This module treats ``loc_id`` as the reserve geographic identifier and every
external or adjacent geography family as a reference system that can be connected
to or from it. Public MCP tools should wrap these functions instead of carrying
their own ZIP, NWS, tribal, or admin-specific conversion logic.
"""

from __future__ import annotations

import math
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from contracts.material_policy import public_source_license

from ..duckdb_helpers import is_cloud_mode, path_to_uri, quote_ident, run_df, select_rows
from ..geometry_handlers import get_location_info, get_selection_geometries, get_selection_geometry_metadata
from ..paths import DATA_ROOT
from .admin_hierarchy import infer_admin_level_from_loc_id
from .geography_reference import (
    canonicalize_loc_id,
    classify_loc_id_family,
    load_country_code_aliases,
    load_un_m49_to_iso3,
    legacy_geometry_ids_for_local_id,
    translate_geometry_id_to_local_id,
    translate_loc_id_to_geometry_id,
)
from .geometry_catalog import (
    free_shape_access_summary,
    geometry_capability_summary,
    load_country_geometry_catalog,
    load_geometry_catalog,
    published_geometry_catalog_records,
    public_geometry_catalog_records,
    resolve_geometry_name,
)
from .external_reference_adapters import (
    GERS_SYSTEM,
    ExternalReferenceUnavailable,
    adapter_available,
    adapter_public_entry,
    admitted_external_adapters,
    country_loc_id_aliases,
    edge_dict,
    external_primary_loc_ids,
    external_system_aliases,
    get_external_adapter,
    lookup_external_edges,
    lookup_external_edges_batch,
    lookup_loc_id_edges,
    lookup_loc_id_edges_batch,
)
from .geography_relationships import resolve_historical_country_reference
from .loc_id_resolution import (country_scope_guidance, resolve_admin_text_to_loc_id,
                                resolve_country_name, reviewed_admin_alias)
from .family_admin_crosswalk import (
    admin_level_name,
    resolve_admin_ids_to_family,
    resolve_admin_to_family,
    resolve_family_to_admin,
    resolve_family_ids_to_admin,
)


LOC_ID_SYSTEM = "daedalmap.loc_id"
ADMIN_SYSTEM = "admin_boundary"
FAMILY_DEFAULT_SYSTEMS = {
    "marine_jurisdiction": "marine_eez",
}
US_ZCTA_GEOID_SYSTEM = "usa.census.2020.zcta5.geoid"
PUBLIC_ZIP_ALIASES = frozenset({US_ZCTA_GEOID_SYSTEM, "overlay_zcta", "zcta", "zip", "zip_code", "zipcode", "postal_code"})

SYSTEM_ALIASES = {
    "loc_id": LOC_ID_SYSTEM,
    "locid": LOC_ID_SYSTEM,
    "daedalmap": LOC_ID_SYSTEM,
    "daedalmap_loc_id": LOC_ID_SYSTEM,
    "admin": ADMIN_SYSTEM,
    "admin_name": ADMIN_SYSTEM,
    "admin_text": ADMIN_SYSTEM,
    "place_name": ADMIN_SYSTEM,
    "admin_geometry": ADMIN_SYSTEM,
    "administrative_boundary": ADMIN_SYSTEM,
    "administrative_boundaries": ADMIN_SYSTEM,
    "zcta": "overlay_zcta",
    "zip": "overlay_zcta",
    "zip_code": "overlay_zcta",
    "zipcode": "overlay_zcta",
    "postal_code": "overlay_zcta",
    "nws_zone": "overlay_nws_public_zone",
    "nws_public": "overlay_nws_public_zone",
    "nws_public_zone": "overlay_nws_public_zone",
    "nws_fire": "overlay_nws_fire_weather_zone",
    "nws_fire_zone": "overlay_nws_fire_weather_zone",
    "nws_fire_weather": "overlay_nws_fire_weather_zone",
    "fire_weather_zone": "overlay_nws_fire_weather_zone",
    "tribal": "overlay_tribal",
    "tribal_area": "overlay_tribal",
    "tribal_lands": "overlay_tribal",
    "eez": "marine_eez",
    "exclusive_economic_zone": "marine_eez",
    "iho": "water_body",
    "iho_water_body": "water_body",
    "nuts": "regional_base",
    "eurostat_nuts": "regional_base",
    "historical": "historical_country",
    "historical_country_name": "historical_country",
    "iso3166_3": "historical_country",
    "iso_3166_3": "historical_country",
    "geoid": "us_census_geoid",
    "census_geoid": "us_census_geoid",
    "census_2020_geoid": "us_census_geoid",
    "us_census_2020_geoid": "us_census_geoid",
    "fips": "us_census_geoid",
    "us_fips": "us_census_geoid",
    "census_fips": "us_census_geoid",
    **external_system_aliases(),
}


def _postal_input(system, value, country):
    """Only shorten a syntactically complete Canadian postcode in a Canadian route."""
    key = str(system or "").strip().lower().replace("-", "_").replace(" ", "_")
    if key == "can.statcan.fsa.code" or (
        key in {"postal_area", "postal_code", "fsa"} and str(country or "").strip().upper() == "CAN"
    ):
        text = str(value or "").strip().upper()
        match = re.fullmatch(r"([ABCEGHJ-NPRSTVXY][0-9][ABCEGHJ-NPRSTVWXYZ])(?: ?[0-9][ABCEGHJ-NPRSTVWXYZ][0-9])?", text)
        return "can.statcan.fsa.code", match[1] if match else value
    return system, value


def _postal_request(request):
    system, value = _postal_input(request.get("from_system"), request.get("value"),
                                  request.get("iso3") or request.get("country_hint"))
    return {**request, "from_system": system, "value": value} if system != request.get("from_system") or value != request.get("value") else request


def _normalize_system(system: str | None) -> str:
    value = str(system or "").strip().lower().replace("-", "_").replace(" ", "_")
    return SYSTEM_ALIASES.get(value, value)


def _conversion_target(system: str | None, iso3: str | None) -> str:
    target = _normalize_system(system)
    if str(iso3 or "").upper() == "USA":
        return {"county": "admin_2", "congressional_district": "congressional_district_119"}.get(target, target)
    return target


def _unique_catalog_country_for_reference_system(system: str) -> str | None:
    """Infer scope only when the published catalog declares one country.

    This keeps generic batch conversion fast for country-owned systems such as
    ZCTA without encoding their country in the tool. A system published by
    multiple countries remains ambiguous until the caller supplies a scope.
    """
    normalized = _normalize_system(system)
    countries = {
        str(entry.get("country_code") or "").strip().upper()
        for entry in (load_geometry_catalog().get("reference_systems") or [])
        if isinstance(entry, dict)
        and _normalize_system(entry.get("system")) == normalized
        and bool(entry.get("callable"))
        and str(entry.get("publication_status") or "").strip().lower()
        in {"published", "approved_for_publication"}
        and len(str(entry.get("country_code") or "").strip()) == 3
    }
    return next(iter(countries)) if len(countries) == 1 else None


def verify_loc_ids(values: Any) -> set[str]:
    """Return the canonical subset of ``values`` that name a maintained identity.

    Two independent sources of evidence, because neither is complete on its own.
    The reference graph knows shapeless families such as ``can_economic_region``
    that carry no polygon, while the geometry banks cover countries the active
    country-scoped graph does not reach. A value confirmed by either is real; a
    value confirmed by neither is not a loc_id we hold.

    This exists because string shape is not identity. A dash-separated token
    looks exactly like a loc_id whether or not it is one, so echoing it back
    fabricates an identifier the caller cannot tell from a real one until it
    fails downstream. The marine EEZ branch already refuses on that principle;
    this helper lets every other passthrough refuse the same way.
    """
    candidates: list[str] = []
    seen: set[str] = set()
    for value in values or []:
        canonical = canonicalize_loc_id(str(value or "").strip())
        if canonical and canonical not in seen:
            seen.add(canonical)
            candidates.append(canonical)
    if not candidates:
        return set()

    verified: set[str] = set()
    try:
        payload = get_geometry_references(candidates, include_polygon=False, include_info=False)
    except Exception:
        payload = {}
    for row in payload.get("results") or []:
        if not isinstance(row, dict) or not row.get("has_shape"):
            continue
        row_loc_id = canonicalize_loc_id(str(row.get("loc_id") or ""))
        if row_loc_id:
            verified.add(row_loc_id)

    remaining = [value for value in candidates if value not in verified]
    if not remaining:
        return verified
    try:
        from .reference_graph import identity as graph_identity
    except Exception:
        return verified
    for value in remaining:
        try:
            if graph_identity(value):
                verified.add(value)
        except Exception:
            continue
    return verified


def _external_route_error(system: str) -> dict[str, str]:
    return {"code": "external_system_unavailable",
            "message": f"The selected {system} bridge could not be read or verified. This is not evidence that the identifier is absent."}


def resolve_external_reference(
    system: str,
    value: str,
    *,
    country_scope: str | None = None,
    source_release: str | None = None,
    internal_release: str | None = None,
    limit: int | None = 10,
) -> dict[str, Any]:
    """Resolve an admitted external id through typed relationship edges.

    Only an explicit ``equivalent_identity`` edge may recommend a loc_id.
    ``contained_by`` and ``overlaps`` edges remain visible without becoming an
    identity claim. No target-admin argument exists on this boundary.
    """
    adapter = get_external_adapter(system)
    text = str(value or "").strip()
    normalized_system = adapter.system if adapter else _normalize_system(system)
    if adapter is None:
        return {"ok": False, "from_system": normalized_system, "input": value,
                "error": {"code": "external_system_not_admitted", "message": "external reference system is not admitted"}}
    if not text:
        return {"ok": False, "from_system": normalized_system, "input": value,
                "error": {"code": "external_id_required", "message": "value is required"}}
    if not adapter_available(adapter):
        return {"ok": False, "from_system": adapter.system, "input": value,
                "error": {"code": "external_system_unavailable", "message": "external reference system has no admitted, verified crosswalk"}}
    try:
        edges = lookup_external_edges(
            adapter.system,
            text,
            source_release=source_release,
            internal_release=internal_release,
            country_scope=country_scope,
        )
    except ExternalReferenceUnavailable:
        return {"ok": False, "from_system": adapter.system, "input": value,
                "error": _external_route_error(adapter.system)}
    return _external_reference_payload(adapter, value, text, edges, limit=limit)


def _external_reference_payload(
    adapter,
    original_value: Any,
    text: str,
    edges: list[Any],
    *,
    limit: int | None,
) -> dict[str, Any]:
    """Shape one external-reference result after a shared edge query."""
    if not edges:
        return {"ok": False, "from_system": adapter.system, "input": original_value,
                "error": {"code": "external_reference_not_found", "message": "no admitted typed edge matches that external identifier"}}
    equivalences = [edge for edge in edges if edge.is_equivalence]
    relationships = [edge for edge in edges if not edge.is_equivalence]
    relationships.sort(key=lambda edge: (-(edge.geometry_confidence or 0.0), edge.loc_id))
    if limit is not None:
        relationships = relationships[: max(0, int(limit) - (1 if equivalences else 0))]
    from bridge_tools_shared import bridge_edge

    relationship_rows = []
    for edge in relationships:
        row = edge_dict(edge)
        evidence = bridge_edge(row, system=adapter.system)
        row.update({key: evidence[key] for key in (
            "loc_area_share", "external_area_share", "area_overlap_status",
        )})
        relationship_rows.append(row)
    if not equivalences:
        return _clean_json({
            "ok": False,
            "status": "relationship_only",
            "from_system": adapter.system,
            "input": original_value,
            "resolved_loc_id": None,
            "error": {
                "code": "external_reference_has_no_equivalence",
                "message": "maintained containment or overlap edges exist, but none asserts identity equivalence",
            },
            "relationships": relationship_rows,
            "relationship_count": len(relationships),
            "source_releases": sorted({edge.source_release for edge in edges if edge.source_release}),
            "internal_releases": sorted({edge.internal_release for edge in edges if edge.internal_release}),
        })
    equivalent_loc_ids = sorted({edge.loc_id for edge in equivalences})
    if len(equivalent_loc_ids) != 1:
        return _clean_json({
            "ok": False,
            "status": "conflicting_equivalence",
            "from_system": adapter.system,
            "input": original_value,
            "resolved_loc_id": None,
            "error": {
                "code": "external_reference_conflicting_equivalence",
                "message": "the admitted crosswalk asserts equivalence to more than one loc_id",
            },
            "relationships": [edge_dict(edge) for edge in equivalences] + relationship_rows,
            "relationship_count": len(edges),
        })
    equivalences.sort(key=lambda edge: (edge.partition_id or "", edge.edge_id or ""))
    primary = equivalences[0]
    stored_loc_id = primary.loc_id
    country = primary.country or stored_loc_id.split("-", 1)[0]
    country_alias = (country_loc_id_aliases(country, [stored_loc_id]).get(stored_loc_id)
                     if stored_loc_id.startswith(country + "-G") else None)
    resolved_loc_id = country_alias or stored_loc_id
    payload = {
        "ok": True,
        "from_system": adapter.system,
        "input": original_value,
        "resolved_loc_id": resolved_loc_id,
        "resolved_family": _reference_family(resolved_loc_id),
        "match_type": "exact_identifier_equivalence",
        "relationship_type": primary.relationship_type,
        "identity_confidence": primary.identity_confidence,
        "geometry_confidence": primary.geometry_confidence,
        "source_level": primary.source_level,
        "external_subtype": primary.external_subtype,
        "edge_id": primary.edge_id,
        "partition_id": primary.partition_id,
        "bridge_generation_id": primary.bridge_generation_id,
        "edge_content_hash": primary.edge_content_hash,
        "country": primary.country,
        "source_release": primary.source_release,
        "internal_release": primary.internal_release,
        "relationships": relationship_rows,
        "relationship_count": len(relationships),
    }
    if country_alias:
        payload["bridge_loc_id"] = stored_loc_id
        payload["identity_translation"] = {
            "bridge_loc_id": stored_loc_id,
            "country_loc_id": country_alias,
            "source": "global_to_preferred_lookup",
        }
    return _clean_json(payload)


def resolve_gers_division(value: str, *, limit: int | None = 10) -> dict[str, Any]:
    """Compatibility wrapper for the generic admitted external adapter."""
    payload = resolve_external_reference(GERS_SYSTEM, value, limit=limit)
    # Preserve the pre-registry response vocabulary while callers migrate to
    # source_release/internal_release/external_subtype/source_level.
    payload.setdefault("overture_release", payload.get("source_release"))
    payload.setdefault("spine_vintage", payload.get("internal_release"))
    payload.setdefault("overture_subtype", payload.get("external_subtype"))
    payload.setdefault("admin_level", payload.get("source_level"))
    payload.setdefault("iso3", payload.get("country"))
    payload.setdefault("overlaps", payload.get("relationships") or [])
    payload.setdefault("overlap_count", payload.get("relationship_count") or 0)
    if payload.get("match_type") == "exact_identifier_equivalence":
        payload["match_type"] = "exact_identifier_crosswalk"
    if payload.get("relationship_type") == "equivalent_identity":
        payload["relationship_type"] = "equivalence"
    error = payload.get("error") if isinstance(payload.get("error"), dict) else {}
    compatibility_codes = {
        "external_id_required": "gers_id_required",
        "external_reference_not_found": "gers_division_not_found",
        "external_reference_has_no_equivalence": "gers_division_has_no_primary_match",
    }
    if error.get("code") in compatibility_codes:
        payload["error"] = {**error, "code": compatibility_codes[error["code"]]}
    return payload


def gers_primary_loc_ids(values: Any) -> dict[str, list[str]]:
    """Compatibility wrapper; only equivalence edges participate."""
    return external_primary_loc_ids(GERS_SYSTEM, list(values or []))


def _reference_family(loc_id: str, *, admin_level: Any = None) -> str | None:
    if admin_level is not None and not str(loc_id).upper().startswith("MARINE"):
        return classify_loc_id_family(loc_id)
    try:
        from .reference_graph import identity as graph_identity

        row = graph_identity(loc_id) or {}
        family = row.get("geography_family") or row.get("family")
        if family:
            return family
    except Exception:
        pass
    return classify_loc_id_family(loc_id)


def _canonical_graph_loc_id(loc_id: str) -> str:
    """Resolve a preferred public loc_id without guessing between targets."""
    canonical = canonicalize_loc_id(loc_id)
    try:
        from .reference_graph import resolve_public_loc_id

        resolved = resolve_public_loc_id(canonical)
        if resolved.get("ok") and resolved.get("loc_id"):
            return str(resolved["loc_id"])
    except Exception:
        pass
    return canonical


def resolve_loc_id_input(loc_id: str) -> dict[str, Any]:
    """Return canonical input metadata for any runtime accepting a loc_id."""
    canonical = canonicalize_loc_id(loc_id)
    fallback = {
        "ok": True,
        "status": "unchanged",
        "requested_loc_id": canonical,
        "loc_id": canonical,
        "resolved_from_public_alias": False,
    }
    try:
        from .reference_graph import resolve_public_loc_id

        return resolve_public_loc_id(canonical)
    except Exception:
        # A graph outage must not disable canonical geometry-bank lookup.
        return fallback


def resolve_loc_id_inputs(loc_ids: list[str]) -> list[dict[str, Any]]:
    """Batch form of :func:`resolve_loc_id_input` for geometry tool paths."""
    canonical = [canonicalize_loc_id(loc_id) for loc_id in loc_ids]
    try:
        from .reference_graph import resolve_public_loc_ids

        return resolve_public_loc_ids(canonical)
    except Exception:
        return [{
            "ok": True, "status": "unchanged", "requested_loc_id": value,
            "loc_id": value, "resolved_from_public_alias": False,
        } for value in canonical]


def _public_alias_error(resolution: dict[str, Any], *, shape: bool = False) -> dict[str, Any]:
    result = {
        "ok": False,
        "loc_id": resolution.get("requested_loc_id"),
        "requested_loc_id": resolution.get("requested_loc_id"),
        "canonical_loc_id": None,
        "error": resolution.get("error") or {
            "code": "public_loc_id_resolution_failed",
            "message": "preferred public loc_id could not be resolved safely",
        },
    }
    if resolution.get("candidate_loc_ids"):
        result["candidate_loc_ids"] = resolution.get("candidate_loc_ids")
    if resolution.get("reference_systems"):
        result["reference_systems"] = resolution.get("reference_systems")
    if shape:
        result["has_shape"] = False
    return result


def _attach_public_alias_resolution(result: dict[str, Any], resolution: dict[str, Any]) -> dict[str, Any]:
    if not resolution.get("resolved_from_public_alias"):
        return result
    return {
        **result,
        "requested_loc_id": resolution.get("requested_loc_id"),
        "resolved_from_public_alias": True,
        "public_alias": resolution.get("public_alias"),
        "public_alias_reference_system": resolution.get("reference_system"),
    }


def _clean_json(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return None if math.isnan(value) or math.isinf(value) else value
    if hasattr(value, "item"):
        try:
            return _clean_json(value.item())
        except Exception:
            pass
    if isinstance(value, dict):
        return {str(key): _clean_json(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_clean_json(item) for item in value]
    return str(value)


def geometry_supersession_notice(
    loc_id: str,
    record: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """Describe an evidenced successor without substituting or fetching it."""
    item = record if isinstance(record, dict) else {}
    requested = canonicalize_loc_id(loc_id)
    raw_targets: list[Any] = []
    for key in ("superseded_by", "successor_loc_id", "successor_loc_ids"):
        value = item.get(key)
        if isinstance(value, (list, tuple, set)):
            raw_targets.extend(value)
        elif value not in (None, ""):
            raw_targets.append(value)

    lifecycle = str(item.get("lifecycle_status") or item.get("status") or "").strip().lower()
    valid_to = item.get("valid_to") or item.get("valid_to_date")
    historical_record = valid_to not in (None, "") or lifecycle in {"historical", "retired", "superseded"}
    relationship_evidence: list[str] = []
    if not raw_targets and historical_record:
        try:
            from .reference_graph import lifecycle_successors

            for edge in lifecycle_successors(requested):
                raw_targets.append(edge["loc_id"])
                if edge.get("event_id"):
                    relationship_evidence.append(edge["event_id"])
        except Exception:
            # Optional lifecycle evidence must not prevent serving the requested record.
            pass
    if not raw_targets and historical_record:
        try:
            from .reference_graph import relationships_for_loc_id

            for edge in relationships_for_loc_id(requested, direction="both", limit=100):
                relationship_type = str(
                    edge.get("relationship_type") or edge.get("semantic_type") or ""
                ).strip().lower().replace("-", "_").replace(" ", "_")
                source = canonicalize_loc_id(str(edge.get("source_loc_id") or ""))
                target = canonicalize_loc_id(str(edge.get("target_loc_id") or ""))
                successor = None
                if source == requested and relationship_type in {
                    "superseded_by", "replaced_by", "successor", "became",
                }:
                    successor = target
                elif target == requested and relationship_type in {
                    "supersedes", "replaces", "successor_of",
                }:
                    successor = source
                if successor:
                    raw_targets.append(successor)
                    evidence_id = str(edge.get("relationship_id") or "").strip()
                    if evidence_id:
                        relationship_evidence.append(evidence_id)
        except Exception:
            # Historical data remains usable even if optional relationship
            # discovery is unavailable. Never turn a successor hint into a
            # requirement for serving the requested record.
            pass

    targets = sorted({
        canonicalize_loc_id(str(value))
        for value in raw_targets
        if str(value or "").strip() and canonicalize_loc_id(str(value)) != requested
    })
    if not targets:
        return None
    successor_text = targets[0] if len(targets) == 1 else ", ".join(targets)
    notice: dict[str, Any] = {
        "status": "superseded",
        "requested_loc_id": requested,
        "successor_loc_ids": targets,
        "successor_included": False,
        "requires_explicit_selection": True,
        "prompt": f"This has been superseded by {successor_text}. Would you like that instead?",
    }
    if len(targets) == 1:
        notice["successor_loc_id"] = targets[0]
    if relationship_evidence:
        notice["relationship_evidence"] = sorted(set(relationship_evidence))
    return notice


def _attach_geometry_supersession(
    result: dict[str, Any],
    requested_loc_id: str,
    record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    notice = geometry_supersession_notice(requested_loc_id, record or result)
    if notice:
        return {**result, "supersession": notice}
    return result


def _first_populated(mapping: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        value = mapping.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text and text.lower() not in {"nan", "nat", "<na>"}:
            return value
    return None


def _catalog_crosswalk_path(artifact: dict[str, Any]) -> Path | None:
    rel = str(artifact.get("artifact_path") or "").strip()
    if not rel:
        return None
    from .geometry_storage_layout import country_crosswalk_artifact_path

    return country_crosswalk_artifact_path(
        Path(DATA_ROOT), rel, cloud_mode=is_cloud_mode(),
    )


def _crosswalk_source_names(artifact: dict[str, Any]) -> set[str]:
    """Return every normalized family name that may select a crosswalk."""
    values = [artifact.get("source_family"), *(artifact.get("source_family_aliases") or [])]
    return {
        _normalize_system(str(value))
        for value in values
        if str(value or "").strip()
    }


def _crosswalk_artifacts(
    *,
    source_family: str | None = None,
    target_admin_level: int | str | None = None,
    iso3: str | None = None,
    relationship_vintage: str | None = None,
) -> list[dict[str, Any]]:
    source = _normalize_system(source_family) if source_family else None
    level = admin_level_name(target_admin_level) if target_admin_level not in (None, "") else None
    country = str(iso3 or "").strip().upper()
    vintage = str(relationship_vintage or "").strip()
    out: list[dict[str, Any]] = []
    for artifact in load_geometry_catalog().get("crosswalk_artifacts") or []:
        if not isinstance(artifact, dict) or str(artifact.get("status") or "") != "complete":
            continue
        if source and source not in _crosswalk_source_names(artifact):
            continue
        if level and str(artifact.get("target_admin_level") or "").strip().lower() != level:
            continue
        path = _catalog_crosswalk_path(artifact)
        if country and path and f"_{country.lower()}.parquet" not in path.name.lower():
            continue
        if vintage and str(artifact.get("relationship_vintage") or "") != vintage:
            continue
        if path and (path.exists() or is_cloud_mode()):
            out.append(artifact)
    out.sort(
        key=lambda item: (
            str(item.get("relationship_vintage") or "") != "usa_geometry_current",
            -int(item.get("row_count") or 0),
            str(item.get("artifact_path") or ""),
        )
    )
    return out


def _first_crosswalk_artifact(**filters: Any) -> dict[str, Any] | None:
    artifacts = _crosswalk_artifacts(**filters)
    return artifacts[0] if artifacts else None


def native_padding_candidates(country, values):
    """One missing digit in fixed-width official codes. Never auto-correct."""
    widths = {"DEU": (5, 8, 12), "MEX": (5,), "FRA": (5,), "ITA": (6,)}
    return {v: "0" + v for v in values if v.isascii() and v.isdigit()
            and len(v) + 1 in widths.get(country, ())}


def _padding_error(value, padded):
    return {"ok": False, "from_system": "admin.native_id", "input": value,
            "error": {"code": "needs_clarification",
                      "message": f"{padded} also appears in the country index. Check the original "
                                 "column width and source edition before choosing an identity.",
                      "suggested_identifier": padded}}


def _normalize_source_loc_id(source_family: str, value: str, iso3: str) -> str:
    text = str(value or "").strip()
    family = _normalize_system(source_family)
    country = str(iso3 or "USA").strip().upper() or "USA"
    if country == "GBR" and re.fullmatch(r"[a-zA-Z][0-9]{8}", text):
        return text.upper()
    if family == "overlay_zcta" and text.isdigit() and len(text) == 5:
        return f"{country}-Z-{text}"
    if family == "overlay_nws_public_zone" and len(text) == 6 and text[:2].isalpha() and text[2].upper() == "Z":
        return f"{country}-NWSZ-{text.upper()}"
    if family == "overlay_nws_fire_weather_zone" and len(text) == 6 and text[:2].isalpha() and text[2].upper() == "Z":
        return f"{country}-NWSFZ-{text.upper()}"
    if family in {"usa.census.2025.aiannhce", "usa.census.aiannhce"} and text.isdigit() and len(text) <= 4:
        return text.zfill(4)
    return text


"""Resolvers that reach loc_id on their own, without a crosswalk artifact.

A family carrying one of these answers name and point lookups directly, so it
stays exchangeable even though it owns no crosswalk row. Every other geometry or
reference-graph family needs a built crosswalk before a conversion can succeed.
"""
SELF_RESOLVING_RESOLVERS = frozenset({
    "named geometry catalog",
    "admin geometry name and point resolver",
})

_ALWAYS_EXCHANGEABLE_ROLES = frozenset({
    "reserve", "exact_identifier_system", "external_reference_bridge", "canonical_reference_system",
    "preferred_public_loc_id",
})


def _mark_exchangeability(system: dict[str, Any], crosswalk_systems: set[str]) -> None:
    """Record whether a listed system can actually be converted through loc_id.

    Listing a family the conversion tools will refuse sends agents into
    guaranteed failures, so state the resolution path instead of implying one
    exists for everything in the catalog.
    """
    role = str(system.get("role") or "")
    resolver = str(system.get("resolver") or "").strip().lower()
    name = str(system.get("system") or "")
    if name in crosswalk_systems:
        system["exchangeable"] = True
        system["exchange_via"] = "crosswalk_artifact"
        return
    if resolver in SELF_RESOLVING_RESOLVERS:
        system["exchangeable"] = True
        system["exchange_via"] = "self_resolving_geometry"
        return
    if role in _ALWAYS_EXCHANGEABLE_ROLES:
        system["exchangeable"] = True
        system["exchange_via"] = (
            "reserve" if role == "reserve" else
            "preferred_public_loc_id" if role == "preferred_public_loc_id" else
            "canonical_crosswalk" if role == "canonical_reference_system" else
            "typed_external_reference_edges" if role == "external_reference_bridge" else
            "exact_identifier_crosswalk"
        )
        return
    system["exchangeable"] = False
    system["exchange_via"] = None
    system["exchange_status"] = "no_crosswalk_artifact"


def _resolve_eez_by_country(text: str) -> dict[str, Any] | None:
    """Resolve a country name or ISO3 code to its maintained EEZ.

    EEZ ids carry the owning ISO3, so the country crosswalk already answers
    this; only the name-to-code step was missing. Returns the sovereign zone
    and lists any dependency zones separately rather than guessing between
    them - Australia owns five, and picking one silently would be wrong.
    """
    from .geography_reference import load_country_name_to_iso3_map

    candidate = str(text or "").strip()
    if not candidate:
        return None
    iso3 = candidate.upper() if len(candidate) == 3 and candidate.isalpha() else ""
    if not iso3:
        iso3 = str(load_country_name_to_iso3_map().get(candidate.casefold(), "")).upper()
    if not iso3:
        return None

    catalog = load_geometry_catalog()
    objects = {
        str(entry.get("loc_id")): entry
        for entry in catalog.get("named_reference_objects") or []
        if isinstance(entry, dict) and str(entry.get("family")) == "marine_eez"
    }
    primary = objects.get(f"EEZ-{iso3}")
    if not primary:
        return None
    return {
        "loc_id": primary.get("loc_id"),
        "label": primary.get("label"),
        "family": "marine_eez",
        "country_iso3": iso3,
        "resolved_from": "country_iso3_crosswalk",
    }


def _catalog_crosswalks(
    *, country_scope: str | None = None, read_wip: bool = False,
) -> list[dict[str, Any]]:
    """Return canonical crosswalk records; source manifests never reach callers."""
    country = str(country_scope or "").strip().upper()
    global_catalog = load_geometry_catalog()
    has_profile = any(
        isinstance(item, dict)
        and str(item.get("country_code") or "").upper() == country
        for item in global_catalog.get("country_profiles") or []
    )
    source_catalog = (
        load_country_geometry_catalog(country) if country and has_profile else global_catalog
    )
    if country and not source_catalog.get("crosswalks"):
        source_catalog = global_catalog
    records = []
    for item in source_catalog.get("crosswalks") or []:
        if not isinstance(item, dict):
            continue
        if not read_wip and (
            item.get("publication_status") != "published" or item.get("callable") is not True
        ):
            continue
        if country and str(item.get("country_code") or "").upper() != country:
            continue
        record = dict(item)
        path = _direct_crosswalk_path(record)
        record["available_in_active_data_plane"] = bool(
            record.get("callable")
            and (is_cloud_mode() or (path is not None and path.is_file()))
        )
        records.append(record)
    return records


def _direct_crosswalk_path(record: dict[str, Any]) -> Path | None:
    path = str(record.get("artifact_path") or "").strip()
    return DATA_ROOT / path if path else None


class CrosswalkRouteError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _direct_crosswalk_route(
    records: list[dict[str, Any]], *, source_system: str, target_system: str,
    crosswalk_id: str | None = None,
) -> tuple[dict[str, Any] | None, bool, dict[str, str] | None]:
    """Choose one declared relationship artifact before reading any payload."""
    matches = []
    for record in records:
        if record.get("execution_strategy") not in {"direct_relationship_artifact", "measured_relationship_artifact"}:
            continue
        forward = record.get("source_system") == source_system and record.get("target_system") == target_system
        reverse = record.get("target_system") == source_system and record.get("source_system") == target_system
        if forward or reverse:
            matches.append((record, bool(forward)))
    selected_id = str(crosswalk_id or "").strip()
    if selected_id:
        matches = [(record, forward) for record, forward in matches if record.get("crosswalk_id") == selected_id]
        if not matches:
            return None, False, {"code": "crosswalk_route_invalid", "message": f"crosswalk_id '{selected_id}' is not published for {source_system} -> {target_system}"}
    if len(matches) > 1:
        ids = ", ".join(sorted(str(record.get("crosswalk_id")) for record, _forward in matches))
        return None, False, {"code": "crosswalk_route_ambiguous", "message": f"{source_system} -> {target_system} has multiple published crosswalks; pass one crosswalk_id: {ids}"}
    if not matches:
        return None, False, None
    record, forward = matches[0]
    path = _direct_crosswalk_path(record)
    if path is None or (not is_cloud_mode() and not path.is_file()):
        return None, False, {"code": "crosswalk_unavailable", "message": f"selected crosswalk '{record.get('crosswalk_id')}' has no available artifact"}
    return record, forward, None


def _conversion_limit(limit):
    from mapmover.resource_policy import current_policy

    size = max(1, int(limit or 10))
    return min(size, 100) if current_policy().hosted else size


def _direct_crosswalk_matches(
    *, from_system: str, value: str, to_system: str | None, iso3: str, limit: int,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Execute one typed relationship artifact in either direction."""
    source_system = _normalize_system(from_system)
    target_system = _normalize_system(to_system) if to_system else None
    text = str(value or "").strip()
    normalized = _normalize_source_loc_id(source_system, text, iso3)
    catalog_records = _catalog_crosswalks(country_scope=iso3)
    ordered_records = sorted(
        catalog_records,
        key=lambda item: str(item.get("source_system") or "") != source_system,
    )
    for record in ordered_records:
        if record.get("execution_strategy") not in {"direct_relationship_artifact", "measured_relationship_artifact"}:
            continue
        forward = str(record.get("source_system") or "") == source_system
        reverse = str(record.get("target_system") or "") == source_system
        if target_system:
            forward = forward and str(record.get("target_system") or "") == target_system
            reverse = reverse and str(record.get("source_system") or "") == target_system
        if not forward and not reverse:
            continue
        path = _direct_crosswalk_path(record)
        if path is None or (not is_cloud_mode() and not path.is_file()):
            continue
        input_prefix = "source" if forward else "target"
        output_prefix = "target" if forward else "source"
        frame = select_rows(
            path,
            exact_filters={f"{input_prefix}_loc_id": normalized},
            order_by=f"rank_by_{input_prefix}_area",
            limit=_conversion_limit(limit),
        )
        if frame.empty:
            frame = select_rows(
                path,
                exact_filters={f"{input_prefix}_id": text},
                order_by=f"rank_by_{input_prefix}_area",
                limit=_conversion_limit(limit),
            )
        if frame.empty:
            continue
        return record, _shape_direct_crosswalk_rows(record, frame.to_dict(orient="records"), forward=forward)
    return None, []


def _shape_direct_crosswalk_rows(
    record: dict[str, Any], raw_rows: list[dict[str, Any]], *, forward: bool,
) -> list[dict[str, Any]]:
    input_prefix = "source" if forward else "target"
    output_prefix = "target" if forward else "source"
    return [{
        "system": record.get(f"{'target' if forward else 'source'}_system"),
        "value": raw.get(f"{output_prefix}_loc_id") or raw.get(f"{output_prefix}_id"),
        "reference_id": raw.get(f"{output_prefix}_id"),
        "name": raw.get(f"{output_prefix}_name"),
        "source_area_share": raw.get("source_area_share"),
        "target_area_share": raw.get("target_area_share"),
        "is_primary": raw.get("is_primary"),
        "relationship_vintage": raw.get("relationship_vintage") or record.get("relationship_vintage"),
        "crosswalk_id": record.get("crosswalk_id"),
        "direction": "forward" if forward else "reverse",
        "input_loc_id": raw.get(f"{input_prefix}_loc_id"),
        "input_reference_id": raw.get(f"{input_prefix}_id"),
        "input_name": raw.get(f"{input_prefix}_name"),
        "input_family_id": record.get(f"{'source' if forward else 'target'}_family_id"),
    } for raw in raw_rows]


def _select_direct_crosswalk_rows(
    path: Path, *, input_column: str, normalized_values: list[str], raw_values: list[str],
    rank_column: str, limit: int,
):
    """Read canonical and native IDs from one selected artifact in one query."""
    canonical = list(dict.fromkeys(value for value in normalized_values if value))
    raw = list(dict.fromkeys(value for value in raw_values if value))
    if not canonical and not raw:
        return None
    canonical_placeholders = ", ".join("?" for _ in canonical)
    raw_placeholders = ", ".join("?" for _ in raw)
    id_column = input_column.removesuffix("_loc_id") + "_id"
    sql = (
        f"SELECT * FROM read_parquet(?) WHERE "
        f"{quote_ident(input_column)} IN ({canonical_placeholders}) "
        f"OR {quote_ident(id_column)} IN ({raw_placeholders}) "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {quote_ident(input_column)} "
        f"ORDER BY {quote_ident(rank_column)} ASC NULLS LAST) <= ?"
    )
    return run_df(sql, [path_to_uri(path), *canonical, *raw, limit])


def _direct_crosswalk_matches_batch(
    *, from_system: str, values: list[str], to_system: str, iso3: str, limit: int,
    crosswalk_id: str | None = None, catalog_records: list[dict[str, Any]] | None = None,
) -> dict[str, tuple[dict[str, Any], list[dict[str, Any]]]]:
    """Match one selected artifact with one scan for a homogeneous group."""
    source_system = _normalize_system(from_system)
    target_system = _normalize_system(to_system)
    requested = list(dict.fromkeys(str(value or "").strip() for value in values if str(value or "").strip()))
    matches: dict[str, tuple[dict[str, Any], list[dict[str, Any]]]] = {}
    maximum = _conversion_limit(limit)
    record, forward, route_error = _direct_crosswalk_route(
        catalog_records if catalog_records is not None else _catalog_crosswalks(country_scope=iso3),
        source_system=source_system, target_system=target_system, crosswalk_id=crosswalk_id,
    )
    if route_error:
        raise CrosswalkRouteError(route_error["code"], route_error["message"])
    if record is None:
        return matches
    input_prefix = "source" if forward else "target"
    rank_column = f"rank_by_{input_prefix}_area"
    normalized = {value: _normalize_source_loc_id(source_system, value, iso3) for value in requested}
    frame = _select_direct_crosswalk_rows(
        _direct_crosswalk_path(record), input_column=f"{input_prefix}_loc_id",
        normalized_values=list(normalized.values()), raw_values=requested,
        rank_column=rank_column, limit=maximum,
    )
    rows = [] if frame is None or frame.empty else frame.to_dict(orient="records")
    by_normalized: dict[str, list[int]] = {}
    by_reference: dict[str, list[int]] = {}
    for index, raw in enumerate(rows):
        by_normalized.setdefault(str(raw.get(f"{input_prefix}_loc_id") or ""), []).append(index)
        by_reference.setdefault(str(raw.get(f"{input_prefix}_id") or ""), []).append(index)
    for value in requested:
        selected_indexes = set(by_normalized.get(normalized[value], []))
        selected_indexes.update(by_reference.get(value, []))
        selected = [rows[index] for index in sorted(selected_indexes)]
        if selected:
            selected.sort(key=lambda raw: (raw.get(rank_column) is None, raw.get(rank_column) or 0))
            matches[value] = (record, _shape_direct_crosswalk_rows(record, selected[:maximum], forward=forward))
    return matches


def list_reference_systems(
    *, country_scope: str | None = None, include_crosswalks: bool = False,
    read_wip: bool = False, lite_scope_only: bool = False,
) -> dict[str, Any]:
    """Return the currently discoverable reference systems and crosswalks."""
    country = str(country_scope or "").strip().upper()
    if lite_scope_only:
        if not country:
            return {"ok": False, "error": {"code": "country_scope_required"}}
        from .reference_graph import _graph_json

        scope = _graph_json(DATA_ROOT / "geometry" / "discovery" / "scopes" / f"{country}.json") or {}
        catalog = load_geometry_catalog()
        from contracts.geometry_catalog import geometry_scope_fingerprint

        scope_fingerprint = scope.get("scope_fingerprint")
        expected_fingerprint = geometry_scope_fingerprint(catalog, country)
        if scope_fingerprint and scope_fingerprint == expected_fingerprint:
            systems = [
                {**system, "family_id": family["family_id"], "country_scope": country}
                for family in scope.get("families") or []
                for system in family.get("identifier_systems") or []
            ]
            source = "scope_sidecar"
        else:
            # A catalog revision in another scope must not disable identifier
            # lookup. Stale sidecar examples are omitted; the selected catalog
            # remains the callable-system authority for this country.
            systems = [
                {**system, "country_scope": country}
                for system in published_geometry_catalog_records(catalog, "reference_systems")
                if str(system.get("country_code") or "").upper() == country
                and system.get("callable") is True
            ]
            source = "selected_catalog"
        if not systems:
            # New scope releases can have a pinned native alias index before
            # curated examples exist. Admit only systems with verified routes.
            from .reference_graph import (
                ReferenceRouteUnavailable, _alias_system_index_rows,
                _selected_alias_paths, reference_graph_roots,
            )
            profile = next((p for p in catalog.get("country_profiles", [])
                            if p.get("country_code") == country and p.get("release_status")
                            in {"published", "approved_for_publication"}), None)
            if profile and profile.get("reference_graph_manifest_sha256"):
                try:
                    root = reference_graph_roots().get(country)
                    if root:
                        native = sorted({name for name, _ in _alias_system_index_rows(str(root), is_cloud_mode())
                                         if name.endswith(".native_id")})
                        if native and _selected_alias_paths(root, systems=tuple(native)):
                            systems = [dict(system=name, country_scope=country, callable=True,
                                            family_id="administrative" if name == "admin.native_id"
                                            else name.removesuffix(".native_id")) for name in native]
                            source = "selected_alias_index"
                except ReferenceRouteUnavailable:
                    systems = []
        if not systems:
            code = ("reference_examples_not_selected" if not is_cloud_mode()
                    else "reference_scope_metadata_unavailable")
            return {"ok": False, "error": {"code": code}}
        return {"ok": True, "country_scope": country, "systems": systems,
                "system_count": len(systems), "scope_fingerprint": expected_fingerprint,
                "metadata_source": source}
    global_catalog = load_geometry_catalog()
    has_profile = any(
        isinstance(item, dict)
        and str(item.get("country_code") or "").upper() == country
        for item in global_catalog.get("country_profiles") or []
    )
    catalog = load_country_geometry_catalog(country) if country and has_profile else global_catalog
    if country and not catalog.get("country_profile") and has_profile:
        catalog = global_catalog
    systems: dict[str, dict[str, Any]] = {
        LOC_ID_SYSTEM: {
            "system": LOC_ID_SYSTEM,
            "label": "DaedalMap loc_id",
            "role": "reserve",
            "bidirectional": True,
        },
    }
    if not country or country == "USA":
        systems["us_census_geoid"] = {
            "system": "us_census_geoid",
            "label": "US Census GEOID",
            "role": "exact_identifier_system",
            "country_scope": "USA",
            "supported_geo_levels": ["admin_1", "admin_2", "admin_3", "admin_4", "admin_5"],
            "supported_vintages": ["2020"],
            "resolver": "exact_identifier_crosswalk",
            "bidirectional": False,
        }
    # The default list is a discovery index, so do not materialize more than a
    # thousand rich crosswalk records (or probe their local artifact paths).
    # Callers opt into that detail after selecting a country/system.
    canonical_crosswalks = (
        _catalog_crosswalks(country_scope=country, read_wip=read_wip)
        if include_crosswalks else []
    )
    if include_crosswalks:
        available_crosswalk_count = len(canonical_crosswalks)
    else:
        available_crosswalk_count = sum(
            1
            for item in catalog.get("crosswalks") or []
            if isinstance(item, dict)
            and (read_wip or (item.get("publication_status") == "published" and item.get("callable") is True))
            and (not country or str(item.get("country_code") or "").upper() == country)
        )
    canonical_systems = [
        item for item in catalog.get("reference_systems") or []
        if isinstance(item, dict)
        and (not country or str(item.get("country_code") or "").upper() == country)
        and (read_wip or item.get("callable") is True)
    ]
    for entry in canonical_systems:
        system = str(entry.get("system") or "").strip()
        if not system:
            continue
        entry_country = str(entry.get("country_code") or "").strip().upper()
        current = systems.get(system)
        if current and current.get("role") != "canonical_reference_system":
            scopes = set(current.get("country_scopes") or [])
            if entry_country:
                scopes.add(entry_country)
            current["country_scopes"] = sorted(scopes)
            continue
        if current:
            scopes = set(current.get("country_scopes") or [])
            if current.get("country_scope"):
                scopes.add(str(current["country_scope"]))
            if entry_country:
                scopes.add(entry_country)
            current.update({
                "country_scope": entry_country if len(scopes) == 1 else None,
                "country_scopes": sorted(scopes),
                "exchangeable": bool(current.get("exchangeable") or entry.get("callable")),
                "exchange_via": "canonical_crosswalk" if current.get("exchangeable") or entry.get("callable") else None,
                "input_crosswalk_count": int(current.get("input_crosswalk_count") or 0) + int(entry.get("input_crosswalk_count") or 0),
                "output_crosswalk_count": int(current.get("output_crosswalk_count") or 0) + int(entry.get("output_crosswalk_count") or 0),
            })
            continue
        systems[system] = {
            "system": system,
            "label": entry.get("label") or system.replace("_", " ").title(),
            "role": "canonical_reference_system",
            "country_scope": entry_country or None,
            "country_scopes": [entry_country] if entry_country else [],
            "family_id": entry.get("family_id"),
            "exchangeable": bool(entry.get("callable")),
            "exchange_via": "canonical_crosswalk" if entry.get("callable") else None,
            "input_crosswalk_count": entry.get("input_crosswalk_count"),
            "output_crosswalk_count": entry.get("output_crosswalk_count"),
        }
    for adapter in admitted_external_adapters():
        if adapter_available(adapter):
            systems[adapter.system] = adapter_public_entry(adapter)
    if include_crosswalks or country:
        try:
            from .reference_graph import public_alias_reference_systems

            for entry in public_alias_reference_systems(iso3=country or None):
                system = str(entry.get("system") or "").strip()
                if not system:
                    continue
                systems[system] = {
                    **entry,
                    "label": "DaedalMap preferred public loc_id",
                    "role": "preferred_public_loc_id",
                    "country_scope": country or (system.split(".")[2].upper() if len(system.split(".")) > 2 else None),
                    "bidirectional": True,
                    "resolver": "preferred_public_loc_id",
                }
        except Exception:
            pass
    for family in catalog.get("geometry_families") or []:
        if not isinstance(family, dict):
            continue
        if country:
            continue
        system = str(family.get("family") or "").strip()
        if not system:
            continue
        # External identifier systems are advertised only through their
        # admitted typed adapter. Legacy geometry-family names must not create
        # a second, target-admin-steerable authority path.
        if get_external_adapter(system):
            continue
        existing = systems.get(system)
        if existing:
            if family.get("resolver"):
                existing["resolver"] = family.get("resolver")
            if family.get("feature_count") is not None:
                existing["feature_count"] = family.get("feature_count")
            continue
        systems[system] = {
            "system": system,
            "label": family.get("label") or system,
            "role": "geometry_family",
            "feature_count": family.get("feature_count"),
            "resolver": family.get("resolver"),
        }
    if include_crosswalks:
        try:
            from .reference_graph import reference_graph_families

            for family in reference_graph_families():
                if country:
                    continue
                system = str(family.get("family") or "").strip()
                if not system:
                    continue
                if get_external_adapter(system):
                    continue
                systems.setdefault(system, {
                    "system": system,
                    "label": system.replace("_", " ").title(),
                    "role": "reference_graph_family",
                    "identity_count": family.get("identity_count"),
                    "shape_count": family.get("shape_count"),
                })
        except Exception:
            pass

    crosswalks = []
    crosswalk_systems: set[str] = set()
    for artifact in catalog.get("crosswalk_artifacts") or []:
        if not isinstance(artifact, dict) or str(artifact.get("status") or "") != "complete":
            continue
        artifact_path = str(artifact.get("artifact_path") or "")
        if country and f"_{country}.parquet" not in artifact_path:
            continue
        source = str(artifact.get("source_family") or "").strip()
        if get_external_adapter(source):
            continue
        level = str(artifact.get("target_admin_level") or "").strip()
        # A family renamed by the area-depth migration answers to both names.
        # Without this the canonical name looks unreachable even though its
        # crosswalk exists and is complete.
        for alias in artifact.get("source_family_aliases") or []:
            alias_name = str(alias).strip()
            if alias_name:
                crosswalk_systems.add(alias_name)
        if source:
            crosswalk_systems.add(source)
            systems.setdefault(source, {
                "system": source,
                "label": source.replace("_", " ").title(),
                "role": "reference_system",
            })
        if include_crosswalks:
            source_license = artifact.get("source_license")
            crosswalks.append({
                "source_system": source,
                "target_system": LOC_ID_SYSTEM,
                "target_family": artifact.get("target_family"),
                "target_admin_level": level,
                "relationship_vintage": artifact.get("relationship_vintage"),
                "row_count": artifact.get("row_count"),
                "source_count": artifact.get("source_count"),
                "target_count": artifact.get("target_count"),
                "artifact_path": artifact.get("artifact_path"),
                "license": (public_source_license(source_license) if isinstance(source_license, dict)
                            else source_license),
            })

    for system in systems.values():
        _mark_exchangeability(system, crosswalk_systems)
    ordered = sorted(systems.values(), key=lambda row: (not row.get("exchangeable"), str(row.get("system") or "")))
    if not include_crosswalks:
        lite_keys = {
            "system", "label", "role", "country_scope", "country_scopes",
            "family_id", "exchangeable", "exchange_via", "resolver",
            "exchange_status", "bidirectional", "supported_geo_levels",
            "supported_vintages",
        }
        ordered = [
            {key: value for key, value in row.items() if key in lite_keys and value is not None}
            for row in ordered
        ]
    exchangeable_count = sum(1 for row in ordered if row.get("exchangeable"))
    return _clean_json({
        "ok": True,
        "reserve_system": LOC_ID_SYSTEM,
        "systems": ordered,
        "system_count": len(ordered),
        "exchangeable_count": exchangeable_count,
        "listed_only_count": len(ordered) - exchangeable_count,
        "exchangeability_note": (
            "A system is exchangeable only when it has a real resolution path: the loc_id reserve, an exact "
            "identifier crosswalk, a self-resolving named or admin geometry resolver, or a complete crosswalk "
            "artifact to loc_id. Systems with exchangeable=false are discoverable geometry or reference-graph "
            "families with no built crosswalk; resolve_reference and convert_reference will refuse them."
        ),
        "detail": "full" if include_crosswalks else "lite",
        "crosswalks_included": include_crosswalks,
        "next_call": ({
            "tool": "list_reference_systems",
            "arguments": {
                **({"country_scope": country} if country else {}),
                "include_crosswalks": True,
            },
        } if not include_crosswalks else None),
        "crosswalk_artifacts": crosswalks if include_crosswalks else [],
        "country_scope": country or None,
        "active_data_plane": "cloud" if is_cloud_mode() else "local",
        "crosswalks": canonical_crosswalks if include_crosswalks else [],
        "crosswalk_count": available_crosswalk_count,
        "returned_crosswalk_count": len(canonical_crosswalks),
        "active_data_plane_crosswalk_count": sum(
            1 for item in canonical_crosswalks if item.get("available_in_active_data_plane")
        ),
    })


def _marine_local_candidate_selected(catalog: dict[str, Any]) -> bool:
    """True only for an explicitly selected local Marine graph/catalog pair."""
    return (
        not is_cloud_mode()
        and bool(os.getenv("GEOGRAPHY_GEOMETRY_CATALOG_CANDIDATE"))
        and bool(os.getenv("GEOGRAPHY_MARINE_REFERENCE_GRAPH_ROOT"))
        and any(
            isinstance(row, dict)
            and row.get("release_unit_id") == "MARINE"
            and row.get("release_status") == "unpublished_local_candidate"
            and (row.get("active_release") or {}).get("publication_status") == "unpublished_local_candidate"
            and (row.get("active_release") or {}).get("release_version") == "1.1.0"
            for row in catalog.get("domain_profiles") or []
        )
    )


def _public_catalog_records(catalog: dict[str, Any], key: str) -> list[dict[str, Any]]:
    """Return published MCP rows plus the explicitly selected local Marine candidate."""
    rows = published_geometry_catalog_records(catalog, key)
    if key == "domain_profiles" and _marine_local_candidate_selected(catalog):
        rows.extend(row for row in catalog.get(key) or []
                    if isinstance(row, dict) and row.get("release_unit_id") == "MARINE")
    return rows


def _geometry_catalog_records(
    catalog: dict[str, Any], key: str, *, read_wip: bool,
) -> list[dict[str, Any]]:
    if not read_wip:
        return _public_catalog_records(catalog, key)
    return [dict(item) for item in catalog.get(key) or [] if isinstance(item, dict)]


def _geometry_catalog_counts(catalog: dict[str, Any], *, read_wip: bool = False) -> dict[str, int]:
    counts = {
        key: len(_geometry_catalog_records(catalog, key, read_wip=read_wip))
        for key in (
            "geometry_collections",
            "geometry_banks",
            "geometry_families",
            "crosswalk_artifacts",
            "crosswalks",
            "reference_systems",
            "geometry_products",
            "release_packages",
            "resolver_groups",
            "named_reference_objects",
        )
    }
    counts["country_profiles"] = len(_geometry_catalog_records(catalog, "country_profiles", read_wip=read_wip))
    return counts


def _geometry_catalog_countries(catalog: dict[str, Any], *, read_wip: bool = False) -> list[dict[str, Any]]:
    """Project the catalog-owned active country and family inventory."""
    coverage_by_country = {
        str(item.get("country_code") or "").strip().upper(): item
        for item in catalog.get("country_family_coverage") or []
        if isinstance(item, dict) and str(item.get("country_code") or "").strip()
    }
    countries: list[dict[str, Any]] = []
    for profile in _geometry_catalog_records(catalog, "country_profiles", read_wip=read_wip):
        country_code = str(profile.get("country_code") or "").strip().upper()
        if not country_code:
            continue
        coverage = coverage_by_country.get(country_code) or {}
        levels = [
            int(item["level"])
            for item in profile.get("admin_levels") or []
            if isinstance(item, dict) and str(item.get("level", "")).isdigit()
        ]
        families = [
            {
                "family_id": family.get("family_id"),
                "label": family.get("label"),
                "publication_status": family.get("publication_status"),
                "native_tier_names": family.get("native_tier_names") or [],
                "gap_or_disposition": family.get("gap_or_disposition"),
                "coverage_status": family.get("coverage_status") or "unknown",
                "coverage_complete": bool(family.get("coverage_complete")),
                "coverage_basis": family.get("coverage_basis"),
                "coverage_denominator": family.get("coverage_denominator") or {},
                "covered_jurisdictions": family.get("covered_jurisdictions") or [],
                "unresolved_jurisdictions": family.get("unresolved_jurisdictions") or [],
                "hierarchy_coverage_status": family.get("hierarchy_coverage_status"),
                "hierarchy_coverage_complete": bool(family.get("hierarchy_coverage_complete")),
                "hierarchy_node_count": family.get("hierarchy_node_count"),
            }
            for family in coverage.get("families") or []
            if isinstance(family, dict) and (read_wip or family.get("available") is True)
        ]
        country = {
            "country_code": country_code,
            "label": profile.get("label") or coverage.get("label") or country_code,
            "release_version": profile.get("release_version"),
            "active_admin_depth": coverage.get("active_admin_depth") if coverage.get("active_admin_depth") is not None else (max(levels) if levels else None),
            "available_family_ids": list(coverage.get("available_family_ids") or []),
            "complete_family_ids": list(coverage.get("complete_family_ids") or []),
            "admin_hierarchy_coverage_status": coverage.get("admin_hierarchy_coverage_status"),
            "admin_hierarchy_coverage_complete": bool(coverage.get("admin_hierarchy_coverage_complete")),
            "admin_hierarchy_node_count": coverage.get("admin_hierarchy_node_count"),
            "families": families,
            "query_layout_available": bool(profile.get("query_layout_manifest")),
            "reference_graph_available": bool(profile.get("reference_graph_manifest")),
        }
        if read_wip:
            country.update({
                "release_status": profile.get("release_status"),
                "publication_status": profile.get("publication_status"),
                "runtime_state": profile.get("runtime_state"),
                "candidate_state": profile.get("candidate_state"),
            })
        countries.append(country)
    return sorted(countries, key=lambda item: (str(item.get("label") or ""), item["country_code"]))


def _geometry_catalog_admin_coverage(catalog: dict[str, Any], *, read_wip: bool = False) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    assets = _geometry_catalog_records(catalog, "geometry_products", read_wip=read_wip)
    for asset in assets:
        if not isinstance(asset, dict):
            continue
        coverage = asset.get("admin_coverage")
        if not isinstance(coverage, dict):
            continue
        levels = coverage.get("levels") if isinstance(coverage.get("levels"), list) else []
        rows.append({
            "product_id": asset.get("product_id"),
            "label": asset.get("label"),
            "scope": asset.get("scope") or coverage.get("scope"),
            "family": asset.get("family"),
            "feature_count": asset.get("feature_count"),
            "has_shapes": bool(asset.get("has_shapes")),
            "min_admin_level": coverage.get("min_admin_level"),
            "max_admin_level": coverage.get("max_admin_level"),
            "levels": [
                {
                    "admin_level": item.get("admin_level"),
                    "label": item.get("label"),
                    "row_count": item.get("row_count"),
                    "file_count": item.get("file_count"),
                }
                for item in levels
                if isinstance(item, dict)
            ],
        })
    rows.sort(key=lambda item: (str(item.get("scope") or ""), str(item.get("product_id") or "")))
    return rows


def _geometry_catalog_crosswalk_artifacts(catalog: dict[str, Any], *, read_wip: bool = False) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for artifact in _geometry_catalog_records(catalog, "crosswalk_artifacts", read_wip=read_wip):
        if not isinstance(artifact, dict):
            continue
        source_license = artifact.get("source_license") if isinstance(artifact.get("source_license"), dict) else {}
        rows.append({
            "source_system": artifact.get("source_family"),
            "target_system": LOC_ID_SYSTEM,
            "target_family": artifact.get("target_family"),
            "target_admin_level": artifact.get("target_admin_level"),
            "relationship_vintage": artifact.get("relationship_vintage"),
            "status": artifact.get("status"),
            "row_count": artifact.get("row_count"),
            "source_count": artifact.get("source_count"),
            "target_count": artifact.get("target_count"),
            "license": source_license.get("license"),
            "license_review_status": source_license.get("license_review_status"),
        })
    return rows


def _geometry_catalog_products(catalog: dict[str, Any], *, read_wip: bool = False) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for package in _geometry_catalog_records(catalog, "geometry_products", read_wip=read_wip):
        if not isinstance(package, dict):
            continue
        coverage = package.get("admin_coverage") if isinstance(package.get("admin_coverage"), dict) else {}
        rows.append({
            "product_id": package.get("product_id"),
            "label": package.get("label"),
            "group": package.get("product_group") or package.get("group"),
            "family": package.get("family"),
            "scope": package.get("scope"),
            "summary": package.get("summary"),
            "feature_count": package.get("feature_count"),
            "has_shapes": bool(package.get("has_shapes")),
            "artifact_kind": package.get("artifact_kind"),
            "max_admin_level": coverage.get("max_admin_level"),
        })
    return rows


def _public_runtime_artifacts(value: Any) -> Any:
    """Retain public artifact metadata while withholding storage locations."""
    if isinstance(value, list):
        return [_public_runtime_artifacts(item) for item in value]
    if not isinstance(value, dict):
        return value
    return {
        key: _public_runtime_artifacts(item)
        for key, item in value.items()
        if str(key).lower() not in {"path", "file_path", "artifact_path", "geometry_path"}
        and not str(key).lower().endswith("_path")
    }


def _geometry_catalog_domains(catalog: dict[str, Any], *, read_wip: bool = False) -> list[dict[str, Any]]:
    """Project independently versioned non-country geometry activation."""
    rows: list[dict[str, Any]] = []
    for profile in _geometry_catalog_records(catalog, "domain_profiles", read_wip=read_wip):
        active = profile.get("active_release") if isinstance(profile.get("active_release"), dict) else {}
        artifacts = active.get("runtime_artifacts") if isinstance(active.get("runtime_artifacts"), dict) else {}
        country_components = artifacts.get("country_components") if isinstance(artifacts.get("country_components"), dict) else {}
        rows.append({
            "release_unit_id": profile.get("release_unit_id"),
            "release_unit_kind": profile.get("release_unit_kind"),
            "label": profile.get("label"),
            "family_ids": profile.get("family_ids") or [],
            "release_id": active.get("release_id") or profile.get("release_id"),
            "release_version": active.get("release_version") or profile.get("release_version"),
            "publication_status": active.get("publication_status") or profile.get("release_status"),
            "version_manifest_sha256": active.get("version_manifest_sha256"),
            "runtime_artifacts": _public_runtime_artifacts({
                key: value for key, value in artifacts.items()
                if key != "country_components"
            }),
            "country_component_count": len(country_components),
        })
    return sorted(rows, key=lambda item: str(item.get("release_unit_id") or ""))


def _geometry_catalog_named_reference_objects(
    catalog: dict[str, Any], *, limit: int, read_wip: bool = False,
) -> dict[str, Any]:
    rows: list[dict[str, Any]] = []
    items = [
        item
        for item in _geometry_catalog_records(catalog, "named_reference_objects", read_wip=read_wip)
    ]
    for item in items[: max(0, limit)]:
        rows.append({
            "loc_id": item.get("loc_id"),
            "label": item.get("label"),
            "family": item.get("family"),
            "resolvable": item.get("resolvable"),
            "parent_loc_id": item.get("parent_loc_id"),
            "bank_id": item.get("bank_id"),
        })
    return {"items": rows, "returned": len(rows), "total": len(items), "truncated": len(rows) < len(items)}


def _published_geometry_family_index(catalog: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Index published families by family id and retain only available countries."""
    # This is also the vocabulary rendered by docs_geometry_families.html. It is
    # the naming authority; source-specific reference-system IDs must never be
    # promoted into the top-level family list.
    definitions = {
        str(item.get("family_id") or "").strip(): item
        for item in catalog.get("geometry_family_definitions") or []
        if isinstance(item, dict) and str(item.get("family_id") or "").strip()
    }
    families: dict[str, dict[str, Any]] = {}
    for coverage in _public_catalog_records(catalog, "country_family_coverage"):
        country_code = str(coverage.get("country_code") or "").strip().upper()
        if not country_code:
            continue
        country_label = str(coverage.get("label") or country_code)
        for raw_family in coverage.get("families") or []:
            if not isinstance(raw_family, dict) or raw_family.get("available") is not True:
                continue
            family_id = str(raw_family.get("family_id") or "").strip()
            if not family_id or family_id not in definitions:
                continue
            definition = definitions[family_id]
            entry = families.setdefault(family_id, {
                "family_id": family_id,
                "label": definition.get("label") or family_id.replace("_", " ").title(),
                "short_label": definition.get("short_label"),
                "description": definition.get("description"),
                "examples": list(definition.get("examples") or []),
                "search_terms": list(definition.get("search_terms") or []),
                "countries": [],
                "scopes": [],
                "domain_units": [],
            })
            if country_code == "GLOBAL":
                entry["scopes"].append("GLOBAL")
                entry["domain_units"].append({
                    "unit_id": "GLOBAL",
                    "kind": "global_domain",
                    "domain_type": "baseline",
                    "label": "Global baseline",
                })
            else:
                entry["countries"].append({
                    "country_code": country_code,
                    "label": country_label,
                    "coverage_status": raw_family.get("coverage_status"),
                    "coverage_complete": bool(raw_family.get("coverage_complete")),
                })

    for profile in _public_catalog_records(catalog, "domain_profiles"):
        scope = str(profile.get("release_unit_id") or "").strip().upper()
        active = profile.get("active_release") if isinstance(profile.get("active_release"), dict) else {}
        publication_status = str(active.get("publication_status") or profile.get("release_status") or "").lower()
        if not scope or (publication_status not in {
            "published", "approved_for_publication", "active", "current",
        } and not (scope == "MARINE" and _marine_local_candidate_selected(catalog))):
            continue
        for family_id in profile.get("family_ids") or []:
            family_id = str(family_id or "").strip()
            # Physical masks and raster surfaces are products, not loc_id
            # reference families. They remain in the downloadable catalog.
            if family_id not in definitions or family_id == "physical_surface":
                continue
            definition = definitions[family_id]
            entry = families.setdefault(family_id, {
                "family_id": family_id,
                "label": definition.get("label") or family_id.replace("_", " ").title(),
                "short_label": definition.get("short_label"),
                "description": definition.get("description"),
                "examples": list(definition.get("examples") or []),
                "search_terms": list(definition.get("search_terms") or []),
                "countries": [],
                "scopes": [],
                "domain_units": [],
            })
            if scope not in entry["scopes"]:
                entry["scopes"].append(scope)
            if scope not in {item["unit_id"] for item in entry["domain_units"]}:
                entry["domain_units"].append({
                    "unit_id": scope,
                    "kind": "global_domain",
                    "domain_type": scope.lower(),
                    "label": profile.get("label") or scope,
                })

    for entry in families.values():
        entry["countries"] = sorted(entry["countries"], key=lambda item: item["country_code"])
        entry["scopes"] = sorted(entry.get("scopes") or [])
        entry["domain_units"] = sorted(entry.get("domain_units") or [], key=lambda item: item["unit_id"])
    return families


def geometry_catalog_discovery(
    *, detail: str = "lite", country_scope: str | None = None,
) -> dict[str, Any]:
    """Return the agent-facing geometry catalog used by the unified get_catalog."""
    catalog = load_geometry_catalog()
    selected_country = str(country_scope or "").strip().upper()
    family_index = _published_geometry_family_index(catalog)
    families = []
    for family_id, entry in sorted(family_index.items()):
        countries = entry["countries"]
        if selected_country:
            countries = [item for item in countries if item["country_code"] == selected_country]
            if not countries:
                continue
        row = {
            "pack_id": family_id,
            "label": entry["label"],
            "short_label": entry.get("short_label"),
            "countries": [item["country_code"] for item in countries],
            "country_count": len(countries),
            "scopes": entry.get("scopes") or [],
            "release_units": [
                {"unit_id": item["country_code"], "kind": "country", "label": item["label"]}
                for item in countries
            ] + list(entry.get("domain_units") or []),
            "next_call": {
                "tool": "get_pack",
                "arguments": {"catalog": "geometry", "pack_id": family_id, "detail": "lite"},
            },
        }
        if selected_country:
            row["next_call"]["arguments"]["country_scope"] = selected_country
        if detail == "full":
            row.update({
                "description": entry.get("description"),
                "examples": entry.get("examples") or [],
                "search_terms": entry.get("search_terms") or [],
                "country_details": countries,
                "reference_systems": sorted({
                    str(item.get("system") or "")
                    for item in _public_catalog_records(catalog, "reference_systems")
                    if item.get("callable") is True
                    and str(item.get("family_id") or "") == family_id
                    and (not selected_country or str(item.get("country_code") or "").upper() == selected_country)
                    and str(item.get("system") or "")
                }),
            })
        families.append(_clean_json(row))
    return _clean_json({
        "ok": True,
        "catalog": "geometry",
        "detail": detail,
        "country_scope": selected_country or None,
        "family_count": len(families),
        "families": families,
        "usage": {
            "meaning": "A listed family release unit exists and can be used through loc_id. Release units are countries or global domains.",
            "next_step": "Call get_pack for a family. Add country_scope for a country or release_unit for a global domain when versions, vintages, levels, or artifacts are needed.",
        },
        "download": {
            "download_url": "https://app.daedalmap.com/api/v1/geometry/catalog/download",
            "media_type": "application/json",
        },
    })


def _single_source_year_note(profile: dict, levels: dict) -> str:
    from ..foundation_helpers import load_reference_json

    years = {year for values in levels.values() for year in values}
    # Public profiles retain the manifest digest but omit internal release IDs.
    config = (load_reference_json("selected_discovery.json") or {}).get(profile.get("country_code"))
    if len(years) != 1 or not config or profile.get("release_manifest_sha256") != config["release_manifest_sha256"]:
        return ""
    year = next(iter(years))
    return (f"Only {year} administrative boundaries are held. Date selection starts at the source "
            "effective date. Earlier boundaries are unavailable.")


def administrative_temporal_coverage(profile: dict[str, Any]) -> dict[str, Any]:
    """Publish source years and the selected tools that can use them."""
    raw = profile.get("source_years_by_admin_level") or {}
    levels = {str(level): sorted({year for year in years if type(year) is int})
              for level, years in raw.items() if isinstance(years, list)} if isinstance(raw, dict) else {}
    levels = {level: years for level, years in levels.items() if years and level.isdigit()}
    if not levels:
        return {}
    note = _single_source_year_note(profile, levels)
    return {
        **({"historical_editions_available": False, "coverage_note": note} if note else {}),
        "source_years_by_admin_level": levels,
        "dated_resolve_point_levels": sorted(int(level) for level in levels if int(level) <= 3)
        if profile.get("temporal_point_index") else [],
        "dated_resolve_deep_point_levels": sorted(int(level) for level in levels if int(level) >= 4)
        if profile.get("temporal_deep_index") else [],
        "selection_basis": "latest_available_source_edition_at_or_before_requested_date",
        "selection_note": note or "Use each source edition’s selection_start and selection_end_exclusive. An edition may start after January 1 of its source year.",
    }


def geography_directory() -> dict[str, Any]:
    """Small published family/scope directory; no geometry or graph reads."""
    catalog = load_geometry_catalog()
    if not isinstance(catalog, dict) or not catalog.get("schema_version"):
        return {"ok": False, "catalog": "geometry",
                "error": {"code": "geometry_catalog_unavailable",
                          "message": "The selected geometry catalog is unavailable."}}
    index = _published_geometry_family_index(catalog)
    scopes: dict[str, dict[str, Any]] = {}
    descriptions = {str(item.get("country_code") or "").upper(): item.get("description")
                    for item in _public_catalog_records(catalog, "country_profiles")}
    descriptions.update({str(item.get("release_unit_id") or "").upper(): item.get("description")
                         for item in _public_catalog_records(catalog, "domain_profiles")})
    country_profiles = {str(item.get("country_code") or "").upper(): item
                        for item in _public_catalog_records(catalog, "country_profiles")}
    for domain in catalog.get("domain_profiles") or []:
        if domain.get("release_unit_id") != "GLOBAL" or "named_feature" not in index:
            continue
        bank = ((domain.get("active_release") or {}).get("runtime_artifacts") or {}).get("family_shape_banks", {}).get("named_feature", {})
        sources = [s.get("source_system") for f in domain.get("family_coverage", [])
                   if f.get("family_id") == "named_feature" for s in f.get("source_editions", [])]
        if sources and all(s == "natural_earth_playas" for s in sources) and bank.get("row_count"):
            index = {**index, "named_feature": {**index["named_feature"], "description": (
                f"GLOBAL contains {bank['row_count']:,} Natural Earth playas. "
                "Use country place layers for populated places where available.")}}
    for entry in index.values():
        for country in entry["countries"]:
            key = country["country_code"]
            profile = country_profiles.get(key) or {}
            temporal = administrative_temporal_coverage(profile)
            scopes[key] = {"scope_id": key, "label": country["label"],
                           "description": descriptions.get(key), "release_version": profile.get("release_version"),
                           **({"admin_temporal_coverage": temporal} if temporal else {})}
        for unit in entry.get("domain_units") or []:
            key = unit["unit_id"]
            scopes[key] = {"scope_id": key, "label": unit["label"],
                           "description": descriptions.get(key)}
    return {
        "ok": True, "catalog": "geometry",
        "families": [{"family_id": key, "label": value["label"],
                      "description": value.get("description")} for key, value in sorted(index.items())],
        "scopes": [value for _, value in sorted(scopes.items())],
        "external_bridges": [{
            "bridge_id": row.get("bridge_id"),
            "system": row.get("external_system"),
            "source_release": row.get("external_release"),
            "row_count": row.get("row_count"),
            "discovery_tool": "list_bridges",
            "mcp_endpoint": "https://app.daedalmap.com/mcp/bridges",
        } for row in _public_catalog_records(catalog, "external_reference_bridges")
          if row.get("external_system") and str(row.get("status") or "").lower() in {"admitted", "published", "active"}],
        "download_url": "https://app.daedalmap.com/api/v1/geometry/catalog/download",
    }


def _scope_spine_metadata(profile: dict[str, Any], coverage: dict[str, Any]) -> dict[str, Any]:
    """Shared country/domain spine contract; domain profiles carry their own coverage."""
    from .geometry_catalog import administrative_level_label

    spine = profile.get("spine_coverage") if isinstance(profile.get("spine_coverage"), dict) else coverage
    family_id = spine.get("spine_family_id") or (
        "administrative" if profile.get("country_code") else None)
    active = profile.get("active_release") if isinstance(profile.get("active_release"), dict) else {}
    levels = profile.get("admin_levels") or spine.get("admin_levels") or []
    scope = profile.get("country_code") or ""
    result = {
        "spine_family_id": family_id,
        "release_unit_kind": profile.get("release_unit_kind") or (
            "country" if profile.get("country_code") else None),
        "description": profile.get("description"),
        "release_version": active.get("release_version") or profile.get("release_version"),
        "admin_levels": [{**row, "label": administrative_level_label(scope, int(row["level"]), row.get("label"))}
                         if isinstance(row, dict) and str(row.get("level", "")).isdigit() else row for row in levels],
        "active_admin_depth": spine.get("active_admin_depth"),
        "max_admin_level": spine.get("max_admin_level"),
        "hierarchy_levels": spine.get("admin_hierarchy_levels"),
        "hierarchy_node_count": spine.get("admin_hierarchy_node_count"),
        "hierarchy_coverage_status": spine.get("admin_hierarchy_coverage_status") or next(
            (row.get("coverage_status") for row in profile.get("family_coverage") or []
             if isinstance(row, dict) and row.get("family_id") == family_id), None
        ),
    }
    if scope == "USA":
        result["block_identifier_note"] = (
            "Connecticut block IDs can combine a planning-region parent with a 2020 Census block GEOID. "
            "For example, the 2024 file pairs COUNTYFP 110 with COUNTYFP20 003 in GEOID 090035021001036. "
            "Use parent_id for the selected hierarchy and keep the full source code intact.")
    if family_id == "administrative" and spine.get("admin_hierarchy_node_count") is not None:
        result["hierarchy_count_basis"] = "current_selected_admin_view_by_level"
        result["hierarchy_count_note"] = (
            "This counts the selected hierarchy once; hierarchy_levels reports node counts, "
            "while source years are reported by selected source edition where available. "
            "It is not a total across historical editions."
        )
        if profile.get("release_unit_id") == "GLOBAL":
            result["hierarchy_count_note"] += (
                " GLOBAL includes 16 hierarchy-only reference identities without polygons "
                "(52,860 nodes versus 52,844 selected Admin shapes)."
            )
    for key in ("root_loc_id", "strict_parent_count", "graph_manifest_sha256"):
        if key in spine:
            result[key] = spine[key]
    temporal = administrative_temporal_coverage(profile)
    if temporal:
        result["temporal_coverage"] = temporal
    nodes = spine.get("nodes")
    if isinstance(nodes, list):
        result["nodes"] = [dict(node) for node in nodes
                           if isinstance(node, dict) and node.get("level") in (-1, 0)]
        if family_id == "water_body":
            from .marine_name_presentation import present_marine_name
            for node in result["nodes"]:
                name, source_name = present_marine_name(node.get("name"), family_id)
                node["name"] = name
                if source_name is not None:
                    node["source_name"] = source_name
        result["nodes_omitted_count"] = len(nodes) - len(result["nodes"])
    return result


def _snapshot_levels(banks, scope):
    """Read shape totals only for a complete, fingerprint-matched set of levels."""
    from .snapshot_shape_counts import SNAPSHOTS

    if not banks:
        return []
    snapshot = SNAPSHOTS.get(banks[0].get("representation_fingerprint"), {})
    counts = snapshot.get("counts") or ()
    if (snapshot.get("scope") != scope or len(counts) != len(banks)
            or {b.get("admin_level") for b in banks} != set(range(len(counts)))
            or len({b.get("representation_fingerprint") for b in banks}) != 1):
        return []
    return [{"admin_level": level, "node_count": count,
             **({"source_year": int(vintage[:4])} if vintage else {})}
            for level, (count, vintage) in enumerate(zip(counts, snapshot["vintages"]))]


def geography_detail(*, family_id: str | None = None, scope_id: str | None = None,
                     year: int | None = None) -> dict[str, Any]:
    """Bounded metadata projection from the selected public catalog only."""
    import re

    from .selected_discovery import selected_discovery

    catalog = load_geometry_catalog()
    if not isinstance(catalog, dict) or not catalog.get("schema_version"):
        return {"ok": False, "catalog": "geometry",
                "error": {"code": "geometry_catalog_unavailable",
                          "message": "The selected geometry catalog is unavailable."}}
    selection_year = year if year is not None else datetime.now(timezone.utc).year
    index = _published_geometry_family_index(catalog)
    scope = str(scope_id or "").strip().upper()
    family = str(family_id or "").strip().lower()
    if family and family not in index:
        return {"ok": False, "error": {
            "code": "family_not_found", "message": f"Family '{family}' is not published.",
            "details": {"available_families": sorted(index)},
            "retry_hint": "Choose a family_id from get_catalog(catalog='geometry').",
        }}
    by_family = {fid: {row["country_code"] for row in entry["countries"]} | set(entry.get("scopes") or [])
                 for fid, entry in index.items()}
    valid_scopes = set().union(*by_family.values())
    if scope and scope not in valid_scopes:
        details = {"available_scopes": sorted(by_family[family] if family else valid_scopes)}
        hint = "Choose a published scope from get_catalog(catalog='geometry')."
        message = f"Scope '{scope}' is not published."
        if family in {"", "administrative"} and "GLOBAL" in by_family.get("administrative", set()):
            baseline = next((row for row in catalog.get("global_admin_baseline") or []
                             if isinstance(row, dict) and row.get("country_code") == scope
                             and row.get("geometry_status") == "available"), None)
            if baseline:
                message = f"{scope} has GLOBAL administrative coverage but no separately published country scope."
                details["global_baseline"] = {key: baseline[key] for key in (
                    "country_code", "label", "max_admin_level", "feature_counts_by_level"
                ) if key in baseline}
                hint = "Inspect get_geography(scope_id='GLOBAL', family_id='administrative')."
                if year is not None:
                    details["requested_year"] = year
                    hint += " Baseline counts describe the catalog snapshot. Check the selected edition for the requested year."
            else:
                hint += " For worldwide Admin 0-2 coverage, use get_geography(scope_id='GLOBAL')."
        return {"ok": False, "error": {"code": "scope_not_found", "message": message,
                                       "details": details, "retry_hint": hint}}
    if scope and family and scope not in by_family[family]:
        return {"ok": False, "error": {
            "code": "family_not_available_in_scope",
            "message": f"Family '{family}' is not published for {scope}.",
            "details": {"available_scopes": sorted(by_family[family]), "requested_scope": scope,
                        **({"requested_year": year} if year is not None else {})},
            "retry_hint": "Inspect the selected scope without a family filter to see its published families.",
        }}

    public_banks = _public_catalog_records(catalog, "geometry_banks")
    from contracts.geometry_catalog import geometry_scope_fingerprint
    from .family_point_resolution import MANIFEST_FAMILY_ALIASES
    country_coverage = {str(item.get("country_code") or "").upper(): item
                        for item in _public_catalog_records(catalog, "country_family_coverage")}
    domain_profiles = {
        str(item.get("release_unit_id") or "").upper(): item
        for item in _public_catalog_records(catalog, "domain_profiles")
    }
    country_profiles = {
        str(item.get("country_code") or "").upper(): item
        for item in _public_catalog_records(catalog, "country_profiles")
    }
    admitted_index = catalog.get("family_edition_index")
    has_edition_index = isinstance(admitted_index, list)
    # A release-scoped catalog can still label its selected edition records
    # "candidate" after promotion. Admit only records whose bank and source
    # manifest both belong to that catalog-selected release.
    selected_banks = {
        (str(bank.get("scope") or "").upper(), str(bank.get("bank_id") or "")): bank
        for bank in public_banks if isinstance(bank, dict)
    }
    selected_prefixes = {
        unit: f"geometry/units/{unit}/releases/{profile['release_id']}/"
        for profile in catalog.get("country_profiles") or []
        if isinstance(profile, dict)
        for unit in [str(profile.get("country_code") or "").upper()]
        if unit in country_profiles
        and profile.get("release_status") in {"approved_for_publication", "published"}
        and isinstance(profile.get("release_id"), str) and profile["release_id"]
        and profile.get("release_version") == country_profiles[unit].get("release_version")
        and profile.get("reference_graph_manifest") == country_profiles[unit].get("reference_graph_manifest")
    }
    admitted_rows = [
        item for item in admitted_index or [] if isinstance(item, dict) and (
            str(item.get("publication_status") or "").lower() in
            {"published", "approved_for_publication", "active", "current"}
            or (
                str(item.get("publication_status") or "").lower() == "candidate"
                and (str(item.get("scope_id") or "").upper(), str(item.get("bank_id") or "")) in selected_banks
                and str(selected_banks[(str(item.get("scope_id") or "").upper(), str(item.get("bank_id") or ""))].get("geometry_path") or "").startswith(
                    selected_prefixes.get(str(item.get("scope_id") or "").upper(), "__no_release__")
                )
                and (
                    str(item.get("source_release_id") or "") in (
                        selected_banks[(str(item.get("scope_id") or "").upper(), str(item.get("bank_id") or ""))].get("source_release_ids") or []
                    )
                    or str(item.get("source_release_id") or "").startswith(
                        selected_prefixes.get(str(item.get("scope_id") or "").upper(), "__no_release__")
                    )
                )
            )
        )
    ]
    pairs = []
    scope_revisions = {}
    for fid, entry in sorted(index.items()):
        if family and fid != family:
            continue
        units = [item["country_code"] for item in entry["countries"]] + list(entry.get("scopes") or [])
        for unit in sorted(set(units)):
            if scope and unit != scope:
                continue
            if unit not in scope_revisions:
                scope_revisions[unit] = geometry_scope_fingerprint(catalog, unit)
            domain_profile = domain_profiles.get(unit)
            domain_coverage = {
                str(item.get("family_id") or ""): item
                for item in (domain_profile or {}).get("family_coverage") or []
                if isinstance(item, dict)
            }
            # Bank vintages are hints; the catalog does not yet prove an
            # admitted edition timeline or effective year intervals.
            banks = [bank for bank in public_banks
                     if str(bank.get("scope") or "").upper() == unit
                     and (str(bank.get("family_id") or "") == fid
                          or MANIFEST_FAMILY_ALIASES.get(str(bank.get("family") or ""), str(bank.get("family") or "")) == fid
                          or fid == "administrative" and re.fullmatch(r"admin_[0-6]", str(bank.get("family") or "")))]
            # Snapshot countries store multiple disjoint level selectors in
            # one file. Historical admin_N banks are separate collections.
            spine_banks = [bank for bank in public_banks
                           if fid == "administrative" and bank.get("scope") == unit
                           and bank.get("family") == "admin_boundary"
                           and bank.get("bank_role") == "adopted_country_spine"]
            if spine_banks:
                banks = spine_banks
            active_release = (domain_profile or {}).get("active_release") or {}
            active_artifacts = active_release.get("runtime_artifacts") or {}
            selected_family_banks = active_artifacts.get("family_shape_banks") or {}
            active_bank = selected_family_banks.get(fid) if isinstance(selected_family_banks, dict) else None
            bank_count = (
                1 if isinstance(active_bank, dict) and active_bank.get("sha256")
                else len(banks)
            )
            selected_bank_count = (
                active_bank.get("row_count")
                if isinstance(active_bank, dict) and type(active_bank.get("row_count")) is int
                and active_bank["row_count"] >= 0 and active_bank.get("sha256")
                else None
            )
            legacy_bank_count = (
                sum(int(bank["feature_count"]) for bank in banks)
                if banks and all(type(bank.get("feature_count")) is int
                                 and bank["feature_count"] >= 0 for bank in banks)
                and len({bank.get("geometry_path") for bank in banks}) == len(banks)
                else None
            )
            shape_count = selected_bank_count if selected_bank_count is not None else legacy_bank_count
            shape_count_basis = (
                "selected_release_parquet_footer" if selected_bank_count is not None else
                "sum_of_distinct_selected_bank_feature_counts" if legacy_bank_count is not None else None
            )
            if shape_count is None and unit in country_profiles:
                from .geometry_catalog import selected_family_inventory_bank
                # The public profile omits release_id and release_status. Validate the
                # selected profile against only the banks admitted to this response.
                selected_profile = next((p for p in catalog.get("country_profiles", [])
                                         if p.get("country_code") == unit), {})
                inventory_bank = selected_family_inventory_bank(selected_profile, fid, banks)
                if inventory_bank:
                    shape_count = inventory_bank["row_count"]
                    shape_count_basis = "selected_family_inventory_rows_across_editions"
            snapshot_levels = _snapshot_levels(spine_banks, unit)
            if spine_banks:
                shape_count = sum(item["node_count"] for item in snapshot_levels) if snapshot_levels else None
                shape_count_basis = "selected_spine_has_shape_by_level" if snapshot_levels else None
            if fid == "administrative" and unit in country_profiles:
                declared = country_profiles[unit].get("admin_shape_counts") or {}
                levels = (country_profiles[unit].get("spine_coverage") or {}).get("admin_hierarchy_levels") or []
                if (declared and len(levels) == len(declared)
                        and all(type(n) is int and n >= 0 for n in declared.values())
                        and {str(x.get("admin_level")): x.get("shape_count") for x in levels} == declared):
                    shape_count = sum(declared.values())
                    shape_count_basis = "selected_admin_shape_counts_by_level"
            vintage_years: set[int] = set()
            for bank in banks:
                match = re.search(r"(?:19|20)\d{2}", str(bank.get("vintage") or ""))
                if match:
                    vintage_years.add(int(match.group()))
            if snapshot_levels:
                vintage_years = {item["source_year"] for item in snapshot_levels if "source_year" in item}
            family_coverage = next((item for item in country_coverage.get(unit, {}).get("families") or []
                                    if item.get("family_id") == fid), {})
            if domain_profile:
                family_coverage = domain_coverage.get(fid, {})
            row = {"family_id": fid, "scope_id": unit, "label": entry["label"],
                   "publication_revision": scope_revisions[unit],
                   "coverage_status": family_coverage.get("coverage_status"),
                   "available_levels": snapshot_levels or family_coverage.get("hierarchy_levels") or family_coverage.get("native_tier_names"),
                   "known_vintage_years": sorted(vintage_years),
                   "known_vintage_years_basis": "source_bank_vintage_hint_not_admitted_edition",
                   "effective_year_ranges": None,
                   "selected_geometry_bank_count": bank_count, "has_shapes": bool(bank_count),
                   "selected_shape_count": shape_count,
                   "selected_shape_count_status": "declared" if shape_count is not None else "not_declared",
                   "selected_shape_count_basis": shape_count_basis,
                   "edition_index_status": "available" if has_edition_index else "not_published"}
            if shape_count_basis == "selected_family_inventory_rows_across_editions":
                row["coverage_note"] = "Shape records across all selected source editions. An ID can occur in multiple editions."
            row["free_shape_access"] = free_shape_access_summary(banks)
            authority_scopes = [
                {"scope": bank["electoral_authority_scope"], "bank_id": bank["bank_id"],
                 "label": bank.get("label"), "shape_count": bank.get("feature_count"),
                 "native_subtypes": bank.get("native_subtypes") or [],
                 "source_editions": bank.get("source_editions") or [],
                 "source_jurisdictions": sorted({ref["jurisdiction"] for ref in bank.get("source_licenses") or []
                                                 if ref.get("jurisdiction")})}
                for bank in banks if bank.get("electoral_authority_scope")
            ]
            if authority_scopes:
                row["electoral_authority_scopes"] = sorted(authority_scopes, key=lambda item: (item["scope"], item["bank_id"]))
            if domain_profile:
                row["source_editions"] = [dict(item) for item in family_coverage.get("source_editions") or []]
                from .domain_source_credits import project_edition
                for source in row["source_editions"]:
                    project_edition(unit, active_artifacts, fid, source)
                    if source.get("source_edition_kind") == "verified_content_revision":
                        row["coverage_note"] = (
                            "The upstream revision matches every archived composite file by SHA-256 and size. "
                            "The original checkout is unknown. Member metadata appears in partition citations.")
                if (unit == "GLOBAL" and fid == "named_feature" and row["source_editions"]
                        and all(item.get("source_system") == "natural_earth_playas"
                                for item in row["source_editions"])):
                    row["label"] = "Named features (Natural Earth playas)"
                    row["coverage_note"] = "Only Natural Earth playas are included in this GLOBAL selection."
                row["release_version"] = domain_profile.get("release_version")
                associations = active_artifacts.get("country_associations")
                if fid == "maritime_zone" and isinstance(associations, dict) and associations.get("sha256"):
                    row["country_associations"] = {
                        "basis": associations.get("basis"), "component_count": associations.get("row_count"),
                        "roles": associations.get("roles"), "sha256": associations["sha256"],
                    }
                node_counts = [item.get("node_count") for item in row["source_editions"]
                               if type(item.get("node_count")) is int]
                if node_counts:
                    row["reference_node_count"] = sum(node_counts)
                    row["has_reference_nodes"] = bool(row["reference_node_count"])
                    row["geometry_availability_note"] = (
                        "Reference identities can exist without a selected polygon geometry bank."
                        if not bank_count else "Selected geometry banks and reference identities are counted separately."
                    )
                spine_family = (domain_profile.get("spine_coverage") or {}).get("spine_family_id") or (
                    "administrative" if unit == "GLOBAL" else "water_body" if unit == "MARINE" else None
                )
                if fid == spine_family and family_coverage.get("hierarchy_levels"):
                    row["available_levels"] = family_coverage["hierarchy_levels"]
                elif fid != spine_family and not row["available_levels"]:
                    row["available_levels"] = []
                    row["available_levels_status"] = "no_numbered_levels_declared"
                    row["available_levels_note"] = (
                        "This family publishes features but no numbered hierarchy levels."
                    )
            editions = [dict(item) for item in admitted_rows
                        if str(item.get("scope_id") or "").upper() == unit
                        and str(item.get("family_id") or "") == fid
                        and type(item.get("edition_year")) is int]
            if unit == "CAN" and fid in {"health_region", "school_district", "watershed"}:
                for edition in editions:
                    if (str(edition.get("bank_id") or "").startswith("can_can_provincial_")
                            and len(edition.get("source_reference_urls") or []) > 1):
                        edition["source_authority"] = edition.get("authority")
                        edition["authority"] = "Multiple provincial sources"
                        edition["authority_basis"] = "composite_bank_source_reference_urls"
            years = sorted({item["edition_year"] for item in editions})
            if years:
                row["known_vintage_years"] = years
                row["known_vintage_years_basis"] = "selected_catalog_source_editions"
            if not domain_profile and fid != "administrative":
                row["source_editions"] = editions
                if not row["available_levels"]:
                    row["available_levels"] = []
                    row["available_levels_status"] = "no_numbered_levels_declared"
            if has_edition_index:
                row["edition_years"] = years
                row["edition_years_basis"] = "publisher_source_editions"
                range_fields = ("edition_year", "authority", "effective_start_year", "effective_end_year")
                ranges = dict.fromkeys(tuple(item.get(key) for key in range_fields) for item in editions
                    if (item.get("effective_start_year") is not None or item.get("effective_end_year") is not None)
                    and item.get("effective_coverage_status") not in {
                        "unknown", "observed_only", "source_release_applicability_not_polygon_effective_date",
                    })
                row["effective_year_ranges"] = [dict(zip(range_fields, values)) for values in ranges] or None
            if not has_edition_index:
                row["year_selection"] = {"status": "edition_index_unavailable",
                                         "requested_year": selection_year,
                                         "year_defaulted": year is None,
                                         "selected_edition_year": None, "double_check": True}
            else:
                selected = max((value for value in years if value <= selection_year), default=None)
                row["year_selection"] = {
                    "status": "no_previous_edition" if selected is None else
                              "exact" if selected == selection_year else "previous_available",
                    "requested_year": selection_year, "year_defaulted": year is None,
                    "selected_edition_year": selected,
                    "double_check": selected is not None and selected != selection_year,
                    "editions": [item for item in editions if item["edition_year"] == selected],
                }
            if not years and (bank_count or domain_profile and row.get("source_editions")):
                row["edition_index_status"] = (
                    "source_editions_only"
                    if any(item.get("source_edition") for item in row.get("source_editions") or [])
                    else "source_edition_unrecorded"
                )
                row["year_selection"] = {"status": "no_dated_edition",
                                         "requested_year": selection_year,
                                         "year_defaulted": year is None,
                                         "selected_edition_year": None, "double_check": False,
                                         "editions": []}
            if unit == "CAN" and fid in {"health_region", "school_district", "watershed"}:
                row["authority_scope_note"] = (
                    "This family combines provincial sources. A bank's singular authority field is source metadata, "
                    "not exclusive credit for every source; inspect that bank's source_reference_urls."
                )
                row["year_selection"]["authority_scope_note"] = row["authority_scope_note"]
            if unit == "CAN" and fid == "electoral_district":
                row["family_edition_scope_note"] = (
                    "Vintage hints include banks that are not admitted as selectable editions. "
                    "Each selected edition covers its own bank, subtype, and region; a family-wide year "
                    "does not promise national electoral coverage."
                )
            if unit == "CAN" and fid == "indigenous_land_or_region" and banks and not row["available_levels"]:
                row["available_levels_status"] = "not_hierarchical"
                row["available_feature_types"] = sorted({str(bank["label"]) for bank in banks
                                                         if isinstance(bank.get("label"), str) and bank["label"]})
                row["available_levels_note"] = "These selected feature types do not form a numbered Admin hierarchy."
            # Country Admin temporal editions live in the selected Detail
            # profile by level. A bank vintage alone cannot represent this
            # mixed-depth timeline, and the family edition index omits it.
            profile = country_profiles.get(unit, {})
            by_level = (profile.get("source_years_by_admin_level") or {}
                        if fid == "administrative" and profile.get("detail_temporal_release") else {})
            if isinstance(by_level, dict) and by_level:
                levels = {str(level): sorted({year for year in values if type(year) is int})
                          for level, values in by_level.items() if isinstance(values, list)}
                levels = {level: values for level, values in levels.items() if values}
                if levels:
                    years = sorted({value for values in levels.values() for value in values})
                    selected_by_level = {level: max((value for value in values if value <= selection_year), default=None)
                                         for level, values in levels.items()}
                    selected = max((value for value in years if value <= selection_year), default=None)
                    row["known_vintage_years"] = years
                    row["known_vintage_years_basis"] = "selected_detail_temporal_profile_by_admin_level"
                    row["source_years_by_admin_level"] = levels
                    row["edition_years"] = years
                    row["edition_index_status"] = "selected_detail_temporal_profile_by_admin_level"
                    row["selected_shape_count_note"] = (
                        "For the current selected Admin view, use admin_spine.hierarchy_node_count "
                        "and admin_spine.hierarchy_levels, which include each level's source year. "
                        "A single count across all historical editions is not reported."
                    )
                    row["year_selection"] = {
                        "status": "no_previous_edition" if selected is None else
                                  "exact" if selected == selection_year else "previous_available",
                        "requested_year": selection_year,
                        "year_defaulted": year is None,
                        "selected_edition_year": selected,
                        "selected_source_year_by_admin_level": selected_by_level,
                        "mixed_source_years": len({value for value in selected_by_level.values() if value is not None}) > 1,
                        "double_check": any(value is None or value != selection_year
                                            for value in selected_by_level.values()),
                        "editions": [],
                        "selection_note": "Each Admin level selects its own latest available source edition at or before the requested year; edition_years is their union.",
                    }
            labels = selected_discovery(catalog, unit).get("family_labels", {}).get(fid, {})
            if labels:
                row.update(labels)
                if labels.get("edition_index_status") == "selected_source_snapshot":
                    snapshot = labels["source_editions"][0]
                    row["year_selection"] = {"status": "snapshot_only", "requested_year": selection_year,
                                             "year_defaulted": year is None,
                                             "selected_edition_year": snapshot["edition_year"] if year is None
                                             or selection_year == snapshot["edition_year"] else None,
                                             "double_check": selection_year != snapshot["edition_year"],
                                             "editions": [snapshot]}
            if fid == "administrative" and row.get("source_years_by_admin_level"):
                note = _single_source_year_note(profile, row["source_years_by_admin_level"])
                if note:
                    row["coverage_note"] = note
                    row["historical_editions_available"] = False
            if fid == "protected_area":
                from .geometry_inventory import protected_area_coverage

                row.update(protected_area_coverage(catalog, unit))
            pairs.append(row)
    result = {"ok": True, "catalog": "geometry", "family_id": family or None,
              "scope_id": scope or None, "requested_year": selection_year,
              "year_defaulted": year is None, "coverage": pairs}
    if scope:
        from .bridge_mcp import country_bridge_coverage

        layer_years = sorted({row["year_selection"]["selected_edition_year"] for row in pairs
                              if row["year_selection"]["selected_edition_year"] is not None})
        if len(layer_years) > 1:
            result["mixed_layer_edition_years"] = layer_years
            result["layer_edition_note"] = (
                "Layers use different source edition years. Check the selected edition for each family "
                "and the source edition of each feature when comparing layers."
            )
        if scope in country_profiles and country_profiles[scope].get("release_version"):
            country_url = f"https://www.daedalmap.com/geometry/{scope}"
            result["release_notes_url"] = f"{country_url}/changelog"
            result["country_history_url"] = f"{country_url}/history"
            if scope == "USA":
                from ..runtime_build_info import runtime_build_info
                commit = runtime_build_info()["commit"]
                revision = commit if re.fullmatch(r"[0-9a-f]{40}", commit) else "main"
                result["runtime_notes_url"] = (
                    f"https://github.com/xyver/daedal-map/blob/{revision}/docs/US_CENSUS_COMPARISONS.md#runtime-updates"
                )
                if revision != "main":
                    result["runtime_commit"] = revision
        if scope in country_profiles or scope in domain_profiles or scope in country_coverage:
            result["publication_revision"] = scope_revisions.get(scope) or geometry_scope_fingerprint(catalog, scope)
        result["external_bridges"] = country_bridge_coverage(scope)
        profile = domain_profiles.get(scope)
        if profile:
            result["admin_spine"] = _scope_spine_metadata(profile, {})
        else:
            coverage = country_coverage.get(scope)
            if coverage:
                profile = next((item for item in _public_catalog_records(catalog, "country_profiles")
                                if str(item.get("country_code") or "").upper() == scope), {})
                result["admin_spine"] = _scope_spine_metadata(profile, coverage)
                levels = _snapshot_levels([bank for bank in public_banks if bank.get("scope") == scope
                                           and bank.get("family") == "admin_boundary"
                                           and bank.get("bank_role") == "adopted_country_spine"], scope)
                if levels:
                    result["admin_spine"].update(
                        hierarchy_levels=levels, hierarchy_node_count=sum(item["node_count"] for item in levels),
                        hierarchy_count_basis="selected_spine_has_shape_by_level",
                        hierarchy_count_note="Counts shaped areas in the selected snapshot. Virtual gaps are excluded.",
                    )
    return _clean_json(result)


def geometry_pack_detail(
    pack_id: str, *, country_scope: str | None = None,
    release_unit: str | None = None, detail: str = "lite",
) -> dict[str, Any]:
    """Describe one geometry family globally or within one selected country."""
    catalog = load_geometry_catalog()
    requested = str(pack_id or "").strip()
    selected_country = str(country_scope or "").strip().upper()
    selected_unit = str(release_unit or "").strip().upper()
    family_index = _published_geometry_family_index(catalog)
    references = _public_catalog_records(catalog, "reference_systems")

    normalized = SYSTEM_ALIASES.get(requested.lower(), requested.lower())
    family_id = normalized if normalized in family_index else ""
    if not family_id:
        family_id = next((
            candidate for candidate, system in FAMILY_DEFAULT_SYSTEMS.items()
            if normalized == system and candidate in family_index
        ), "")
    if not family_id:
        for system in references:
            identifiers = {
                str(system.get("system") or "").strip().lower(),
                str(system.get("reference_system_id") or "").strip().lower(),
            }
            if normalized in identifiers or requested.lower() in identifiers:
                family_id = str(system.get("family_id") or "").strip()
                break
    family = family_index.get(family_id)
    if not family:
        return {
            "ok": False,
            "catalog": "geometry",
            "pack_id": requested,
            "error": {
                "code": "geometry_family_not_found",
                "message": f"Geometry family or reference system '{requested}' is not published.",
            },
        }

    countries = family["countries"]
    domain_units = list(family.get("domain_units") or [])
    if selected_country:
        countries = [item for item in countries if item["country_code"] == selected_country]
        if not countries:
            return {
                "ok": False,
                "catalog": "geometry",
                "pack_id": family_id,
                "country_scope": selected_country,
                "error": {
                    "code": "geometry_family_not_found_for_country",
                    "message": f"Family '{family_id}' is not published for {selected_country}.",
                },
            }
    if selected_unit and selected_unit not in {item["unit_id"] for item in domain_units}:
        return {
            "ok": False,
            "catalog": "geometry",
            "pack_id": family_id,
            "release_unit": selected_unit,
            "error": {
                "code": "geometry_family_not_found_for_release_unit",
                "message": f"Family '{family_id}' is not published in release unit {selected_unit}.",
            },
        }

    base = {
        "ok": True,
        "catalog": "geometry",
        "kind": "geometry_family",
        "pack_id": family_id,
        "requested_as": requested if requested != family_id else None,
        "label": family.get("label"),
        "short_label": family.get("short_label"),
        "description": family.get("description"),
        "country_scope": selected_country or None,
        "release_unit": selected_unit or None,
        "country_count": len(countries),
        "countries": [item["country_code"] for item in countries],
        "scopes": family.get("scopes") or [],
        "release_units": [
            {"unit_id": item["country_code"], "kind": "country", "label": item["label"]}
            for item in countries
        ] + domain_units,
        "detail": detail,
        "next_step": {
            "tool": "convert_reference",
            "arguments": {
                "from_system": "<system listed by this family>",
                "value": "<identifier>",
                "to_system": "daedalmap.loc_id",
            },
        },
    }
    if not selected_country and not selected_unit and countries:
        base["next_step"] = {
            "tool": "get_pack",
            "arguments": {
                "catalog": "geometry",
                "pack_id": family_id,
                "country_scope": "<ISO3 from countries>",
                "detail": "full",
            },
        }
        base["usage"] = (
            "This family-level view answers where the family exists. Call get_pack again with "
            "country_scope for country-specific versions, vintages, levels, and artifacts."
        )
        base["country_detail_call"] = {
            "tool": "get_pack",
            "arguments": {
                "catalog": "geometry",
                "pack_id": family_id,
                "country_scope": "<ISO3 from countries>",
                "detail": "full",
            },
        }
        base["release_unit_detail_calls"] = [
            {
                "tool": "get_pack",
                "arguments": {
                    "catalog": "geometry",
                    "pack_id": family_id,
                    "release_unit": item["unit_id"],
                    "detail": "full",
                },
            }
            for item in domain_units
        ]
        return _clean_json(base)

    if not selected_country:
        default_system = FAMILY_DEFAULT_SYSTEMS.get(family_id, family_id)
        domains = []
        for profile in _public_catalog_records(catalog, "domain_profiles"):
            if selected_unit and str(profile.get("release_unit_id") or "").upper() != selected_unit:
                continue
            if family_id not in {str(value or "") for value in profile.get("family_ids") or []}:
                continue
            active = profile.get("active_release") if isinstance(profile.get("active_release"), dict) else {}
            domain = {
                "scope": profile.get("release_unit_id"),
                "label": profile.get("label"),
                "release_id": active.get("release_id") or profile.get("release_id"),
                "release_version": active.get("release_version") or profile.get("release_version"),
                "publication_status": active.get("publication_status") or profile.get("release_status"),
            }
            if detail == "full":
                domain["family"] = next((
                    dict(item) for item in profile.get("family_coverage") or []
                    if isinstance(item, dict) and str(item.get("family_id") or "") == family_id
                ), {})
                domain["package_recipes"] = list(profile.get("package_recipes") or [])
            domains.append(domain)
        base["domains"] = domains
        base["next_step"] = {
            "tool": "convert_reference",
            "arguments": {
                "from_system": default_system,
                "value": "<identifier>",
                "to_system": "daedalmap.loc_id",
            },
        }
        base["usage"] = (
            "This is a published non-country geometry release unit; no ISO3 country drill-down is required."
            if selected_unit else
            "This family is published only in non-country geometry release units; select release_unit if more than one is listed."
        )
        return _clean_json(base)

    coverage_record: dict[str, Any] = {}
    for coverage in _public_catalog_records(catalog, "country_family_coverage"):
        if str(coverage.get("country_code") or "").upper() != selected_country:
            continue
        coverage_record = next((
            dict(item) for item in coverage.get("families") or []
            if isinstance(item, dict)
            and item.get("available") is True
            and str(item.get("family_id") or "") == family_id
        ), {})
        break
    family_systems = [
        dict(item) for item in references
        if item.get("callable") is True
        and str(item.get("country_code") or "").upper() == selected_country
        and str(item.get("family_id") or "") == family_id
    ]
    if family_systems:
        base["next_step"]["arguments"]["from_system"] = family_systems[0].get("system") or family_id
    profile = next((
        dict(item) for item in _public_catalog_records(catalog, "country_profiles")
        if str(item.get("country_code") or "").upper() == selected_country
    ), {})
    base["reference_systems"] = family_systems
    base["country_details"] = countries
    base["release"] = {
        key: profile.get(key)
        for key in ("release_id", "release_version", "graph_release_id", "release_status")
        if profile.get(key) is not None
    }
    if detail == "full":
        base["family"] = coverage_record
        systems = {str(item.get("system") or "") for item in family_systems}
        crosswalks = [
            item for item in _public_catalog_records(catalog, "crosswalks")
            if str(item.get("country_code") or "").upper() == selected_country
            and (
                str(item.get("source_family_id") or "") == family_id
                or str(item.get("target_family_id") or "") == family_id
                or str(item.get("source_system") or "") in systems
                or str(item.get("target_system") or "") in systems
            )
        ]
        base["crosswalk_count"] = len(crosswalks)
        base["crosswalks"] = [
            {key: item.get(key) for key in (
                "crosswalk_id", "source_system", "target_system", "source_family_id",
                "target_family_id", "relationship_type", "relationship_vintage",
                "cardinality", "row_count", "publication_status", "callable",
            ) if item.get(key) is not None}
            for item in crosswalks
        ]
    else:
        base["family"] = {
            key: coverage_record.get(key)
            for key in (
                "family_id", "label", "publication_status", "coverage_status",
                "coverage_complete", "max_admin_level", "native_tier_names",
                "subtypes", "source_ids", "source_releases",
            )
            if coverage_record.get(key) is not None
        }
    return _clean_json(base)


def read_geometry_catalog(
    *, view: str = "capabilities", limit: int | None = 50, country_scope: str | None = None,
    read_wip: bool = False,
) -> dict[str, Any]:
    """Return an agent-oriented published or explicitly authorized WIP view."""
    catalog = load_geometry_catalog()
    selected_country = str(country_scope or "").strip().upper()
    country_catalog = load_country_geometry_catalog(selected_country) if selected_country else {}
    has_country_catalog = bool(country_catalog.get("country_profile"))
    selected_view = str(view or "capabilities").strip().lower().replace("-", "_")
    row_limit = max(1, min(int(limit or 50), 500))
    base = {
        "ok": True,
        "view": selected_view,
        "catalog_surface": "wip" if read_wip else "published",
        "schema_version": catalog.get("schema_version") or catalog.get("_schema_version"),
        "generated_at": catalog.get("generated_at"),
        "app_summary_endpoint": "https://app.daedalmap.com/api/v1/geometry/catalog",
        "download_url": "https://app.daedalmap.com/api/v1/geometry/catalog/download",
        "catalog_path": "geometry/geometry_catalog.json",
        "counts": _geometry_catalog_counts(catalog, read_wip=read_wip),
        "capabilities": geometry_capability_summary(catalog),
        "country_catalog": ({
            "path": f"geometry/countries/{selected_country}/reference/catalog.json",
            "catalog_fingerprint": country_catalog.get("catalog_fingerprint"),
            "summary": country_catalog.get("summary") or {},
        } if has_country_catalog else None),
        "usage": {
            "start_here": "Use capabilities for the concise current coverage model. Use summary or a focused inventory view only when more catalog detail is needed.",
            "loc_id_rule": "Shape and data tools are keyed to DaedalMap loc_id. If an input is not a loc_id, call resolve_reference first.",
            "bulk_rule": "Prepared bulk point requests should provide country_scope and target_admin_level; geometry exports should preflight before create.",
            "wip_rule": (
                "This local-only view may contain staged, blocked, incomplete, or otherwise non-callable records. Use full to inspect complete lifecycle detail."
                if read_wip else
                "This is the published projection. Staged, blocked, and in-progress records are excluded."
            ),
        },
    }
    if selected_view == "capabilities" and selected_country:
        from .geometry_inventory import country_capability_record

        country = country_capability_record(catalog, selected_country)
        if country is None:
            return _clean_json({
                **base,
                "ok": False,
                "country_scope": selected_country,
                "error": {
                    "code": "country_not_found",
                    "message": f"Country {selected_country} is not present in the active geometry catalog.",
                },
            })
        return _clean_json({**base, "country_scope": selected_country, "country": country})
    if selected_view == "capabilities":
        return _clean_json(base)
    if selected_view == "summary":
        if has_country_catalog:
            return _clean_json({
                **base,
                "country_scope": selected_country,
                "country_profile": country_catalog.get("country_profile"),
                "family_coverage": country_catalog.get("family_coverage"),
                "reference_system_count": len(country_catalog.get("reference_systems") or []),
                "crosswalk_count": len(country_catalog.get("crosswalks") or []),
            })
        return _clean_json({
            **base,
            "collections": [
                {key: item.get(key) for key in ("collection_id", "label", "family_count", "feature_count") if item.get(key) is not None}
                for item in _geometry_catalog_records(catalog, "geometry_collections", read_wip=read_wip)
            ],
            "families": [
                {key: item.get(key) for key in ("family", "family_id", "label", "feature_count", "resolver") if item.get(key) is not None}
                for item in _geometry_catalog_records(catalog, "geometry_families", read_wip=read_wip)
            ],
            "admin_coverage": _geometry_catalog_admin_coverage(catalog, read_wip=read_wip),
            "next_calls": {
                "reference_systems": {"tool": "list_reference_systems", "arguments": {"include_crosswalks": False}},
                "shape": {"tool": "get_geometry", "arguments": {"loc_id": "<selected loc_id>", "detail": "lite"}},
            },
        })
    if selected_view == "admin_coverage":
        return _clean_json({**base, "admin_coverage": _geometry_catalog_admin_coverage(catalog, read_wip=read_wip)})
    if selected_view == "countries":
        return _clean_json({**base, "countries": _geometry_catalog_countries(catalog, read_wip=read_wip)})
    if selected_view == "crosswalk_artifacts":
        return _clean_json({
            **base,
            "crosswalk_artifacts": _geometry_catalog_crosswalk_artifacts(catalog, read_wip=read_wip),
        })
    if selected_view == "crosswalks":
        source = country_catalog if has_country_catalog else catalog
        records = _geometry_catalog_records(source, "crosswalks", read_wip=read_wip)
        if selected_country:
            records = [
                item for item in records
                if str(item.get("country_code") or "").upper() == selected_country
            ]
        return _clean_json({
            **base,
            "country_scope": selected_country or None,
            "crosswalks": records[:row_limit],
            "returned": min(len(records), row_limit),
            "total": len(records),
            "truncated": len(records) > row_limit,
        })
    if selected_view == "products":
        return _clean_json({**base, "products": _geometry_catalog_products(catalog, read_wip=read_wip)})
    if selected_view == "domains":
        return _clean_json({**base, "domains": _geometry_catalog_domains(catalog, read_wip=read_wip)})
    if selected_view == "named_reference_objects":
        return _clean_json({**base, "named_reference_objects": _geometry_catalog_named_reference_objects(catalog, limit=row_limit, read_wip=read_wip)})
    if selected_view == "full":
        if not read_wip:
            return _clean_json({
                **base,
                "view": "full_redirect",
                "guidance": "Download the full catalog directly. Use summary, capabilities, or a focused view for MCP discovery.",
            })
        if has_country_catalog:
            return _clean_json({**base, "country_scope": selected_country, "catalog": country_catalog})
        return _clean_json({**base, "catalog": catalog})
    return _clean_json({
        **base,
        "ok": False,
        "error": {
            "code": "invalid_view",
            "message": "view must be one of capabilities, summary, countries, domains, admin_coverage, crosswalk_artifacts, crosswalks, products, named_reference_objects, or full",
        },
    })


def _direct_loc_id_result(value: str, *, request_system: str,
                          resolution: dict[str, Any] | None = None,
                          verified: set[str] | None = None) -> dict[str, Any]:
    if resolution is None:
        resolution = resolve_loc_id_input(value)
    if not resolution.get("ok"):
        return {
            **_public_alias_error(resolution),
            "from_system": request_system,
            "input": value,
            "resolved_loc_id": None,
        }
    loc_id = str(resolution.get("loc_id") or canonicalize_loc_id(value))
    if not loc_id:
        return {
            "ok": False,
            "from_system": request_system,
            "input": value,
            "resolved_loc_id": None,
            "error": {
                "code": "loc_id_required",
                "message": "value is not a parseable loc_id",
            },
        }
    # The canonical status is set only after an exact graph identity lookup.
    # Other statuses still need an existence check before returning the ID.
    if resolution.get("status") != "canonical" and not (
        loc_id in verified if verified is not None else verify_loc_ids([loc_id])
    ):
        return {
            "ok": False,
            "from_system": request_system,
            "input": value,
            "normalized_input": loc_id,
            "resolved_loc_id": None,
            "error": {
                "code": "loc_id_not_found",
                "message": "no maintained identity or geometry matches that loc_id",
            },
        }
    return _attach_public_alias_resolution({
        "ok": True,
        "from_system": request_system,
        "input": value,
        "resolved_loc_id": loc_id,
        "resolved_family": classify_loc_id_family(loc_id),
        "match_type": "loc_id_passthrough",
        "references": [{"system": LOC_ID_SYSTEM, "value": loc_id, "role": "reserve"}],
    }, resolution)


def _admin_text_result(value: str, *, country_hint: str | None, admin_level_hint: int | None, request_system: str) -> dict[str, Any]:
    from .geometry_catalog import administrative_level_label

    raw = resolve_admin_text_to_loc_id(value, country_hint=country_hint, admin_level_hint=admin_level_hint)
    loc_id = raw.get("deepest_resolved_loc_id")
    level = raw.get("deepest_resolved_admin_level")
    label = administrative_level_label(loc_id[:3], int(level[6:])) if loc_id and re.fullmatch(r"admin_\d+", level or "") else None
    scope_note = None
    if label and level != "admin_0" and not raw.get("error"):
        entry = (raw.get("matches") or {}).get(level) or {}
        parent = raw.get("parent_name")
        level_text = level.replace("_", " ").capitalize()
        display = level_text if label.casefold() == level_text.casefold() else f"{label} ({level_text})"
        scope_note = f"Matched {entry.get('name') or loc_id} at {display}."
        if parent and "source hierarchy gap" in parent.casefold():
            scope_note += " The source does not identify a parent administrative area."
        elif parent:
            scope_note += f" Within {parent}."
        if admin_level_hint is None:
            scope_note += " Check the intended level or specify admin_level_hint."
    if loc_id and raw.get("place") and not raw.get("error"):
        place = raw["place"]
        parent = place.get("state_name") or place.get("parent_name")
        area = place.get("area_type") or "populated place"
        scope_note = f"Matched {place.get('name') or value} ({area})"
        if parent:
            scope_note += f" in {parent}"
        scope_note += ". Confirm the locality before using its data."
    if raw.get("historical_name") and scope_note:
        scope_note += " Historical name. Check the year and boundaries before using this modern match."
    from .global_admin_spine_policy import district_metadata, district_product, district_sources
    if loc_id and district_product(loc_id):
        raw.update(district_metadata(loc_id, district_sources(load_geometry_catalog())))
        scope_note = " ".join(filter(None, (scope_note, raw["source_note"])))
    for candidate in [*(raw.get("candidates") or []), *(raw.get("same_area") or [])]:
        if candidate.get("loc_id") and type(candidate.get("admin_level")) is int:
            candidate["admin_level_label"] = administrative_level_label(candidate["loc_id"][:3], candidate["admin_level"])
    return {
        "ok": bool(loc_id) and not raw.get("error"),
        "from_system": request_system,
        "input": value,
        "resolved_loc_id": loc_id,
        "resolved_family": (raw.get("deepest_resolved_family") or raw.get("deepest_resolved_admin_level")
                            or classify_loc_id_family(loc_id)),
        "match_type": raw.get("match_type"),
        "admin_level": level,
        **({"admin_level_label": label} if label else {}),
        **({"scope_note": scope_note} if scope_note else {}),
        "matches": raw.get("matches") or {},
        "error": ({"code": raw["error_code"], "message": raw["error"]}
                  if raw.get("error_code") and raw.get("error") else raw.get("error")),
        **({"source_year": raw["source_year"]} if raw.get("source_year") is not None else {}),
        **({"source_vintage": raw["source_vintage"]} if raw.get("source_vintage") else {}),
        **({"place": raw["place"]} if raw.get("place") else {}),
        **({"related_place": raw["related_place"]} if raw.get("related_place") else {}),
        **({"same_area": raw["same_area"]} if raw.get("same_area") else {}),
        **({"related_county_equivalent": raw["related_county_equivalent"]} if raw.get("related_county_equivalent") else {}),
        **({"parent_loc_id": raw["parent_loc_id"]} if raw.get("parent_loc_id") else {}),
        **({"parent_name": raw["parent_name"]} if raw.get("parent_name") else {}),
        **({"parent_basis": raw["parent_basis"]} if raw.get("parent_basis") else {}),
        **({"candidates": raw["candidates"], "candidate_count": raw.get("candidate_count"),
            "candidates_truncated": raw.get("candidates_truncated", False)} if raw.get("candidates") else {}),
    }


def _historical_us_county_name(text: str) -> list[dict[str, Any]]:
    name, separator, region = text.partition(",")
    if not separator or not name.strip().lower().endswith(" county"):
        return []
    from .detail_temporal_mcp import selected as selected_detail
    from .detail_temporal_release import find_admin_name
    from .graph_name_lookup import spine_candidates

    state = spine_candidates("USA", region.strip(), levels=[1])
    detail = selected_detail("USA")
    if detail is None or state.get("status") != "matched":
        return []
    prefix = state["match"]["loc_id"] + "-"
    editions = detail[0]["records"].get(2) or []
    candidates: dict[str, dict[str, Any]] = {}
    for edition in editions:
        when = edition["selection_start"]
        rows = find_admin_name(detail[0], name.strip(), as_of=when, levels=(2,))
        if not rows:
            rows = find_admin_name(detail[0], name.strip()[:-7].rstrip(), as_of=when, levels=(2,))
        for row in rows:
            if not row["loc_id"].startswith(prefix):
                continue
            if edition["selection_end_exclusive"] is None:
                return []
            candidate = candidates.setdefault(row["loc_id"], {
                "loc_id": row["loc_id"], "name": row["name"], "source_years": [], "suggested_as_of": when,
            })
            candidate["source_years"].append(edition["source_year"])
    return list(candidates.values())


def _global_admin0_identity_result(
    value: str,
    identity: Any | None,
    *,
    system: str = "geoboundaries.code",
    resolved_code: str | None = None,
) -> dict[str, Any]:
    """Return the tiny exact-code result used by single and batch resolution."""
    requested = str(value or "").strip().upper()
    normalized = resolved_code or (load_country_code_aliases().get(requested, requested)
                                   if system == "geoboundaries.code" else requested)
    if identity is None:
        return {
            "ok": False,
            "from_system": system,
            "input": value,
            "normalized_input": normalized,
            "error": {
                "code": "admin_spine_match_not_found",
                "message": "identifier did not match the maintained global Admin0 identity index",
            },
        }
    return {
        "ok": True,
        "from_system": system,
        "input": value,
        "normalized_input": normalized,
        "resolved_loc_id": normalized,
        "resolved_family": "admin_boundary",
        "admin_level": "admin_0",
        "match_type": "admin_spine_code_alias" if requested != normalized else "admin_spine_exact",
        "name": identity.get("name") if hasattr(identity, "get") else None,
        "source_system": identity.get("source_system") if hasattr(identity, "get") else None,
    }


def _unsupported_date(system, value, when):
    hint = ("Omit as_of only if the published edition is acceptable. "
            "For a historical location, use a dated point lookup where supported.")
    return {"ok": False, "from_system": system, "input": value, "requested_as_of": str(when),
            "results": [], "error": {"code": "unsupported_as_of", "retry_hint": hint,
            "message": f"{system} cannot verify a match for {when}. No current result was substituted. " + hint}}


def _static_code_date_error(system, value, when):
    if when is None:
        return None
    source = _normalize_system(system)
    if (source in PUBLIC_ZIP_ALIASES or source in {
        "un.m49", "geoboundaries.code", "admin.native_id", LOC_ID_SYSTEM, "admin_local",
        "water_body", "marine_eez", "regional_base",
    } or source.startswith(("public.", "daedalmap.public.")) or get_external_adapter(source)):
        return _unsupported_date(system, value, when)
    return None


def _check_conversion_date(request, result):
    """A dated success must carry evidence from the actual selection route."""
    when = request.get("as_of")
    if when is None or not result.get("ok"):
        return result
    source = result.get("from") or result
    target = _normalize_system(request.get("to_system") or LOC_ID_SYSTEM)
    if target in {LOC_ID_SYSTEM, "admin_local", "admin_geometry", ADMIN_SYSTEM} and (
        source.get("match_type") in {"selected_source_edition_identity", "selected_source_edition_name"}
        or (source.get("year_selection") and source.get("requested_as_of"))
        or (_normalize_system(request.get("from_system")) == "historical_country"
            and source.get("valid_at_requested_time") is True)
    ):
        return result
    return _unsupported_date(request.get("from_system"), request.get("value"), when)


def _resolve_us_zcta(value: str, *, limit: int | None, as_of: str | None = None) -> dict[str, Any]:
    """Resolve a US ZIP input against the selected Census ZCTA alias system."""
    from .reference_graph import exact_alias_system_route_available, identify_aliases, resolve_alias

    text = str(value or "").strip()
    payload = {"from_system": US_ZCTA_GEOID_SYSTEM, "input": value}
    if re.fullmatch(r"[0-9]{1,5}", text):
        normalized = text.zfill(5)
    elif re.fullmatch(r"[0-9]{5}-[0-9]{4}", text):
        normalized = text[:5]
    else:
        return {"ok": False, **payload, "error": {
            "code": "invalid_us_zip", "message": "Enter a five-digit US ZIP or a ZIP+4 such as 02134-1234.",
        }}
    payload["normalized_input"] = normalized
    match_limit = max(1, limit or 10)
    try:
        matches = resolve_alias(US_ZCTA_GEOID_SYSTEM, normalized, limit=max(2, match_limit),
                                iso3="USA", as_of=as_of)
        if not matches:
            if not exact_alias_system_route_available(US_ZCTA_GEOID_SYSTEM, "USA"):
                raise LookupError("The selected Census ZCTA index is unavailable.")
            matches = identify_aliases([normalized], reference_system=US_ZCTA_GEOID_SYSTEM,
                                       iso3="USA", limit=max(2, match_limit), as_of=as_of)
    except Exception:
        return {"ok": False, **payload, "error": {
            "code": "reference_route_unavailable", "message": "The selected Census ZCTA index is unavailable.",
        }}
    loc_ids = {row["loc_id"] for row in matches if row.get("loc_id")}
    if len(loc_ids) != 1:
        return {"ok": False, **payload, "error": {
            "code": "reference_ambiguous" if loc_ids else "zcta_not_found",
            "message": (
                f"ZIP {normalized} matches more than one Census ZCTA."
                if loc_ids else
                f"ZIP {normalized} has no match in the selected Census ZCTA edition. "
                "Some USPS ZIP Codes, including PO Box-only and organization-specific ZIP Codes, "
                "have no corresponding Census ZCTA."
            ),
        }}
    return _clean_json({"ok": True, **payload, "resolved_loc_id": next(iter(loc_ids)),
                        "resolved_family": "overlay_zcta", "match_type": "reference_graph_alias",
                        "matches": matches, "match_count": len(matches)})


def _retired_geoid(system, value, loc_id, level, valid_to):
    from .detail_temporal_mcp import coverage

    held = coverage(loc_id, level, valid_to=valid_to) or {}
    years = held.get("source_years") or []
    return _clean_json({"ok": False, "from_system": system, "input": value,
        "error": {"code": "historical_reference_requires_as_of",
            "message": "This Census GEOID is historical. Supply as_of to select its source edition.",
            "historical_candidates": [{"loc_id": loc_id, "source_years": years,
                "suggested_as_of": f"{years[-1]}-01-01" if years else None}]}})


def _edition_alias_matches(country, selected, name, when, levels, owner):
    """Use indexed spelling variants only as search terms for the selected edition."""
    from .detail_temporal_release import find_admin_name
    from .graph_name_lookup import spine_candidates

    alias, owner, clarification = reviewed_admin_alias(
        name, country, levels[0] if len(levels) == 1 else None, owner)
    if clarification:
        return []
    target = alias if isinstance(alias, dict) else {"name": alias}
    if target.get("also_admin") and len(levels) > 1:
        # A modern alias can span several levels. Require a specific one
        # rather than silently choosing the first searchable spelling.
        return []
    if target.get("admin_level") is not None:
        if target["admin_level"] not in levels:
            return []
        levels = (target["admin_level"],)
    search = target.get("name") or name
    if search != name and not target.get("include_literal"):
        exact = find_admin_name(selected, search, as_of=when, levels=levels)
        if owner:
            exact = [row for row in exact if row["loc_id"].startswith(owner + "-")]
        if exact:
            return exact
    hits = spine_candidates(country, search, levels=list(levels), parent_loc_id=owner,
                            include_all_levels=len(levels) > 1)
    candidates = [hits["match"]] if hits.get("status") == "matched" else hits.get("candidates", [])
    terms = {(row["name"], row["admin_level"]) for row in candidates if row.get("name") and row["name"] != name}
    if target.get("include_literal"):
        terms.update((label, level) for level in levels for label in (name, search))
    # Never select one arbitrary subset of ambiguous spellings.
    if len(terms) > 8:
        return []
    found = {}
    for label, level in sorted(terms):
        for row in find_admin_name(selected, label, as_of=when, levels=(level,)):
            if not owner or row["loc_id"].startswith(owner + "-"):
                found[row["loc_id"]] = row
    return list(found.values())


def resolve_reference(
    *,
    from_system: str,
    value: str,
    iso3: str | None = None,
    target_admin_level: int | str | None = "admin_2",
    relationship_vintage: str | None = None,
    min_share: float | None = None,
    limit: int | None = 10,
    country_hint: str | None = None,
    admin_level_hint: int | None = None,
    as_of: str | None = None,
    source_release: str | None = None,
    internal_release: str | None = None,
) -> dict[str, Any]:
    """Resolve a reference-system value into one or more ``loc_id`` matches."""
    from_system, value = _postal_input(from_system, value, iso3 or country_hint)
    if date_error := _static_code_date_error(from_system, value, as_of):
        return date_error
    system = _normalize_system(from_system)
    text = str(value or "").strip()
    if not text:
        return {"ok": False, "from_system": system, "input": value, "error": "value is required"}
    if system in {LOC_ID_SYSTEM, "admin_local", "admin_geometry"} or system.startswith(
        ("public.", "daedalmap.public.")
    ):
        return _clean_json(_direct_loc_id_result(text, request_system=system))
    if get_external_adapter(system):
        # External edges own their typed relationship and two release clocks.
        # An admin level is observed metadata, never caller-steerable input.
        payload = resolve_external_reference(
            system,
            text,
            country_scope=country_hint or iso3 or None,
            source_release=source_release,
            internal_release=internal_release,
            limit=limit,
        )
        if system == GERS_SYSTEM:
            # Transitional aliases only; source_level/source_release/
            # internal_release are the canonical generic fields.
            payload.setdefault("admin_level", payload.get("source_level"))
            payload.setdefault("overture_subtype", payload.get("external_subtype"))
            payload.setdefault("overture_release", payload.get("source_release"))
            payload.setdefault("spine_vintage", payload.get("internal_release"))
        return _clean_json(payload)
    if system == "admin.native_id":
        from .reference_graph import ReferenceRouteUnavailable, identify_aliases

        country = str(iso3 or "").strip().upper()
        if not re.fullmatch(r"[A-Z]{3}", country):
            return {"ok": False, "from_system": system, "input": value, "error": {
                "code": "country_scope_required", "message": "admin.native_id requires one ISO3 country."}}
        try:
            text = _normalize_source_loc_id(system, text, country)
            padding = native_padding_candidates(country, [text])
            rows = identify_aliases([text, *padding.values()], iso3=country, reference_system=system, limit=22)
            if padding and any(row.get("external_id") == padding[text] for row in rows):
                return _padding_error(text, padding[text])
        except ReferenceRouteUnavailable as exc:
            return {"ok": False, "from_system": system, "input": value, "error": {
                "code": "reference_route_unavailable", "message": str(exc)}}
        loc_ids = sorted({str(row.get("loc_id") or "") for row in rows if row.get("loc_id")})
        if len(loc_ids) != 1:
            return {"ok": False, "from_system": system, "input": value, "error": {
                "code": "reference_ambiguous" if loc_ids else "reference_not_found",
                "message": "Native identifier maps to multiple places in this country." if loc_ids
                           else "Native identifier is absent from the selected country index."},
                "candidate_loc_ids": loc_ids}
        return _clean_json({"ok": True, "from_system": system, "input": value,
            "normalized_input": text, "resolved_loc_id": loc_ids[0],
            "resolved_family": classify_loc_id_family(loc_ids[0]),
            "match_type": "country_exact_alias_index",
            **({"regional_key": rows[0]["regional_key"], "code_type": "AGS derived from ARS"}
               if rows[0].get("regional_key") else {})})
    if system == "us_census_geoid":
        from .reference_identification import census_geoid_level, census_geoid_to_loc_id, invalid_census_geoid_message

        loc_id = census_geoid_to_loc_id(text)
        level = census_geoid_level(text)
        if not loc_id:
            return {
                "ok": False,
                "from_system": system,
                "input": value,
                "error": {
                    "code": "invalid_census_geoid",
                    "message": invalid_census_geoid_message(text),
                },
            }
        if as_of is not None and level not in {"admin_1", "admin_2", "admin_3"}:
            return _unsupported_date(system, value, as_of)
        source_vintage = "census_2020"
        if as_of is not None or loc_id.startswith("USA-CT-") or level in {"admin_2", "admin_3"}:
            from .reference_graph import identity

            node = (identity(loc_id) or {}) if as_of is None else {}
            if not node and level == "admin_3" and as_of is None:
                return {"ok": False, "from_system": system, "input": value,
                        "error": {"code": "admin_spine_match_not_found",
                                  "message": "No matching Census tract in the selected geography."}}
            vintage = str(node.get("source_vintage") or "")
            if re.fullmatch(r"[0-9]{4}", vintage):
                source_vintage = f"census_{vintage}"
            if node.get("valid_to") or as_of is not None:
                from .detail_temporal_mcp import selected
                from .detail_temporal_release import read_identity_metadata

                if as_of is None:
                    return _retired_geoid(system, value, loc_id, level, node["valid_to"])
                detail = selected(loc_id)
                if detail:
                    when = str(as_of)
                    when += "-01-01" if len(when) == 4 else "-01" if len(when) == 7 else ""
                    try:
                        historical = read_identity_metadata(detail[0], int(level[6:]), loc_id, as_of=when)
                    except (KeyError, ValueError):
                        editions = detail[0].get("records", {}).get(int(level[6:]), [])
                        start = min((row["selection_start"] for row in editions if row.get("selection_start")), default=None)
                        message = (f"Coverage for this level begins on {start}. No current result was substituted."
                                   if start and when < start else "GEOID is absent from the selected source edition.")
                        return _clean_json({"ok": False, "from_system": system, "input": value,
                            "error": {"code": "reference_not_found", "message": message}})
                    return _clean_json({"ok": True, "from_system": system, "input": value,
                        "normalized_input": text, "resolved_loc_id": loc_id, "resolved_family": "admin_boundary",
                        "admin_level": level, "match_type": "selected_source_edition_identity",
                        "source_vintage": f"census_{historical['source_year']}"})
        if as_of is not None:
            return _unsupported_date(system, value, as_of)
        availability = get_geometry_availability([loc_id])
        item = (availability.get("items") or [{}])[0]
        return _clean_json({
            "ok": True,
            "from_system": system,
            "input": value,
            "normalized_input": text,
            "resolved_loc_id": loc_id,
            "resolved_family": "admin_boundary",
            "admin_level": level,
            "match_type": "exact_identifier_crosswalk",
            "geometry_available": bool(item.get("has_shape")),
            "geometry": item,
            "source_vintage": source_vintage,
        })
    if system == "un.m49":
        from .global_admin0_query import load_global_admin0_identities

        key = str(int(text)) if re.fullmatch(r"[0-9]{1,3}", text) else ""
        target = load_un_m49_to_iso3().get(key)
        identities = load_global_admin0_identities([target]) if target else {}
        return _clean_json(_global_admin0_identity_result(
            text, identities.get(target) if identities else None,
            system=system, resolved_code=target,
        ))
    if system == "geoboundaries.code":
        # geoBoundaries Admin0 codes are already canonical ISO3 loc_ids.  A
        # compact identity-index membership test is the entire conversion;
        # opening the all-country reference graph here turns a tiny join into
        # a multi-second scan and adds no evidence.
        from .global_admin0_query import load_global_admin0_identities

        normalized = load_country_code_aliases().get(text.upper(), text.upper())
        identities = load_global_admin0_identities([normalized])
        if identities is not None:
            return _clean_json(_global_admin0_identity_result(text, identities.get(normalized)))
    if system == "water_body":
        from .marine_name_presentation import selected_water_body_names

        matches = selected_water_body_names(load_geometry_catalog(), text)
        if len(matches) == 1:
            match = matches[0]
            return {"ok": True, "from_system": system, "input": value, "resolved_loc_id": match["loc_id"],
                    "resolved_family": "water_body", "match_type": "selected_marine_spine_name", "match": match}
        if matches:
            return {"ok": False, "from_system": system, "input": value, "candidates": matches,
                    "error": {"code": "ambiguous_name", "message": "Multiple selected Marine water bodies match."}}
    if system == ADMIN_SYSTEM:
        # Numeric US administrative identifiers are Census/FIPS GEOIDs, not
        # postal text.  Only accept this interpretation when the maintained
        # geometry exists; otherwise preserve the general admin-text path.
        country = str(country_hint or iso3 or "").strip().upper()
        if as_of is not None and country in {"", "GLOBAL", "MARINE"}:
            return _unsupported_date(system, value, as_of)
        if country == "GLOBAL":
            guidance = country_scope_guidance(text)
            if guidance:
                return {"ok": False, "from_system": system, "input": value,
                        "error": {"code": "reference_ambiguous", "message": guidance}}
            match = resolve_country_name(text, allow_iso2=True) if admin_level_hint in {None, 0} else None
            if match:
                return _clean_json({"ok": True, "from_system": system, "input": value,
                                    "resolved_loc_id": match["loc_id"], "resolved_family": "admin_0",
                                    "admin_level": "admin_0", "name": match.get("name"),
                                    **({"scope_note": match["scope_note"]} if match.get("scope_note") else {}),
                                    "match_type": match["method"], "query_layout": "global_admin0_catalog"})
            return {"ok": False, "from_system": system, "input": value, "error": {
                "code": "reference_not_found",
                "message": "No published country name or synonym matched. Use an ISO3 country scope for subnational names."}}
        if country == "USA" and text.isdigit() and len(text) in {2, 5, 11, 12, 15}:
            census_result = resolve_reference(from_system="us_census_geoid", value=text, iso3="USA", as_of=as_of)
            if as_of is not None:
                return census_result
            if census_result.get("ok") and census_result.get("geometry_available"):
                census_result["from_system"] = system
                census_result["match_type"] = "fips_exact_identifier_crosswalk"
                return _clean_json(census_result)
        if as_of is not None and country:
            from .detail_temporal_mcp import selected as selected_detail
            from .detail_temporal_release import find_admin_name

            detail = selected_detail(country)
            if detail is not None:
                levels = ((int(admin_level_hint),) if admin_level_hint is not None
                          else (0, 1, 2, 3))
                when = (f"{as_of}-01-01" if re.fullmatch(r"[0-9]{4}", as_of)
                        else f"{as_of}-01" if re.fullmatch(r"[0-9]{4}-[0-9]{2}", as_of)
                        else as_of)
                name, separator, region = text.partition(",")
                owner = None
                if separator:
                    parents = find_admin_name(detail[0], region.strip(), as_of=when, levels=(1,))
                    if not parents:
                        parents = _edition_alias_matches(country, detail[0], region.strip(), when, (1,), None)
                    if len(parents) == 1:
                        owner = str(parents[0]["loc_id"])
                    else:
                        name = text
                name = name.strip()
                alias, _, clarification = reviewed_admin_alias(name, country, admin_level_hint, owner)
                if isinstance(alias, dict) and alias.get("also_admin") and len(levels) > 1:
                    clarification = "This alias has multiple administrative interpretations. Specify the level or official name."
                if clarification:
                    return {"ok": False, "from_system": system, "input": value, "as_of": as_of,
                            "error": {"code": "needs_clarification", "message": clarification}}
                matches = [] if alias else find_admin_name(detail[0], name, as_of=when, levels=levels)
                if owner:
                    matches = [row for row in matches if row["loc_id"].startswith(owner + "-")]
                if not matches and not alias and name.lower().endswith(" county") and 2 in levels:
                    matches = find_admin_name(detail[0], name[:-7].rstrip(), as_of=when, levels=(2,))
                    if owner:
                        matches = [row for row in matches if row["loc_id"].startswith(owner + "-")]
                if not matches:
                    matches = _edition_alias_matches(country, detail[0], name, when, levels, owner)
                if len(matches) == 1:
                    match = matches[0]
                    return _clean_json({"ok": True, "from_system": system, "input": value,
                                        "as_of": as_of, "resolved_loc_id": match["loc_id"],
                                        "resolved_family": f"admin_{match['admin_level']}",
                                        "admin_level": f"admin_{match['admin_level']}",
                                        "source_year": match["source_year"],
                                        "match_type": "selected_source_edition_name"})
                return _clean_json({"ok": False, "from_system": system, "input": value,
                                    "as_of": as_of, "error": {
                                        "code": "reference_ambiguous" if matches else "reference_not_found",
                                        "message": "Administrative name is ambiguous in the selected source editions."
                                                   if matches else "Administrative name is absent from the selected source editions."},
                                    "candidate_loc_ids": sorted({row["loc_id"] for row in matches})})
            return _unsupported_date(system, value, as_of)
        current = _admin_text_result(text, country_hint=country_hint or iso3,
                                     admin_level_hint=admin_level_hint, request_system=system)
        if (not current.get("ok") and not current.get("candidates") and as_of is None
                and admin_level_hint is None and current.get("error") == "no direct admin-name match found"):
            from . import geometry_catalog
            from .selected_discovery import selected_discovery
            config = selected_discovery(geometry_catalog.load_geometry_catalog(), country)
            hint = config.get("global_name_guidance", {}).get(" ".join(text.casefold().split()))
            if hint and (resolve_country_name(text) or {}).get("loc_id") == hint["global_loc_id"]:
                current["error"] = dict(hint, code="reference_scope_mismatch", suggested_scope="GLOBAL")
        if (as_of is None and country == "USA" and admin_level_hint in {None, 2}
                and not current.get("resolved_loc_id") and not current.get("candidates")):
            history = _historical_us_county_name(text)
            if history:
                current["error"] = {"code": "historical_reference_requires_as_of",
                                    "message": "This county name is present in historical source editions. Supply as_of to select one.",
                                    "historical_candidates": history}
        return _clean_json(current)
    if system == "historical_country":
        historical = resolve_historical_country_reference(text, as_of=as_of)
        if historical:
            return _clean_json(historical)
        return {
            "ok": False,
            "from_system": system,
            "input": value,
            "as_of": as_of,
            "error": {"code": "historical_reference_not_found", "message": "no maintained historical country assertion matched the value"},
        }
    if system in {"water_body", "marine_eez", "regional_base"}:
        named = resolve_geometry_name(text)
        if named and named.get("loc_id"):
            return _clean_json({
                "ok": True,
                "from_system": system,
                "input": value,
                "resolved_loc_id": named.get("loc_id"),
                "resolved_family": named.get("family") or classify_loc_id_family(named.get("loc_id")),
                "match_type": "named_geometry",
                "match": named,
            })
        if system == "marine_eez":
            # EEZ ids are ISO3-suffixed, but the bank labels them "Australian
            # Exclusive Economic Zone" with no aliases, so a country name never
            # matches by name. Resolve the country first, then the zone.
            eez = _resolve_eez_by_country(text)
            if eez:
                return _clean_json({
                    "ok": True,
                    "from_system": system,
                    "input": value,
                    "resolved_loc_id": eez["loc_id"],
                    "resolved_family": "marine_eez",
                    "match_type": "country_to_eez",
                    "match": eez,
                })
            # Never echo the input back as a loc_id. A fabricated identifier is
            # worse than a refusal because the caller cannot tell it apart from
            # a real one until it fails downstream.
            return _clean_json({
                "ok": False,
                "from_system": system,
                "input": value,
                "error": {
                    "code": "marine_eez_not_found",
                    "message": "no maintained EEZ matched that name, country, or ISO3 code",
                },
            })
        return _clean_json(_direct_loc_id_result(text, request_system=system))

    level = admin_level_name(target_admin_level or "admin_2")
    artifact = _first_crosswalk_artifact(
        source_family=system,
        target_admin_level=level,
        iso3=iso3,
        relationship_vintage=relationship_vintage,
    )
    if not artifact:
        direct_record, direct_matches = _direct_crosswalk_matches(
            from_system=system,
            value=text,
            to_system=None,
            iso3=iso3,
            limit=limit or 10,
        )
        if direct_record and direct_matches:
            primary = direct_matches[0]
            return _clean_json({
                "ok": True,
                "from_system": system,
                "input": value,
                "normalized_input": primary.get("input_reference_id") or text,
                "resolved_loc_id": primary.get("input_loc_id"),
                "resolved_family": primary.get("input_family_id"),
                "match_type": "canonical_crosswalk_identity",
                "crosswalk_id": direct_record.get("crosswalk_id"),
                "relationship_vintage": direct_record.get("relationship_vintage"),
                "lineage": direct_record.get("source_material_identity"),
                "matches": direct_matches,
                "match_count": len(direct_matches),
            })
        try:
            from .reference_graph import identity as graph_identity, resolve_alias

            normalized_alias = _normalize_source_loc_id(system, text, iso3 or "")
            graph_matches = resolve_alias(system, normalized_alias, limit=limit or 10, iso3=iso3, as_of=as_of)
        except Exception:
            graph_matches = []
        if as_of is not None and any("in_force" not in match for match in graph_matches):
            return _unsupported_date(system, value, as_of)
        ended = [match for match in graph_matches if match.get("in_force") is False]
        graph_matches = [match for match in graph_matches if match.get("in_force") is not False]
        if ended and not graph_matches:
            return _clean_json({
                "ok": False, "from_system": system, "input": value,
                "normalized_input": normalized_alias,
                "error": _dated_alias_not_in_force_error(ended),
            })
        if graph_matches:
            primary = graph_matches[0]
            graph_node = graph_identity(str(primary.get("loc_id") or "")) or {}
            return _clean_json({
                "ok": True,
                "from_system": system,
                "input": value,
                "normalized_input": normalized_alias,
                "resolved_loc_id": primary.get("loc_id"),
                "resolved_family": graph_node.get("family") or classify_loc_id_family(primary.get("loc_id")),
                "match_type": "reference_graph_alias",
                **_dated_alias_fields(primary),
                "matches": graph_matches,
                "match_count": len(graph_matches),
            })
        return {
            "ok": False,
            "from_system": system,
            "input": value,
            "error": f"no crosswalk artifact found for {system} -> {level}",
        }
    source_loc_id = _normalize_source_loc_id(system, text, iso3)
    result = resolve_family_to_admin(
        source_loc_id,
        source_family=system,
        target_admin_level=level,
        iso3=iso3,
        crosswalk_path=_catalog_crosswalk_path(artifact),
        min_source_area_share=min_share,
        limit=limit,
    )
    primary = result.get("primary_match") or {}
    return _clean_json({
        "ok": bool(result.get("ok")),
        "from_system": system,
        "input": value,
        "normalized_input": source_loc_id,
        "resolved_loc_id": primary.get("match_loc_id"),
        "resolved_family": "admin_boundary" if primary.get("match_loc_id") else None,
        "match_type": (
            "crosswalk_overlap"
            if primary.get("source_area_share") is not None
            else "crosswalk_identity"
        ),
        "crosswalk": {
            "artifact_path": artifact.get("artifact_path"),
            "relationship_vintage": artifact.get("relationship_vintage"),
            "target_admin_level": level,
        },
        "primary_match": primary,
        "matches": result.get("overlaps") or [],
        "match_count": result.get("overlap_count") or 0,
        "error": result.get("error"),
    })


def _dated_alias_fields(match: dict[str, Any]) -> dict[str, Any]:
    """Edition-selection evidence for a match from a dated alias system."""
    if not match.get("year_selection"):
        return {}
    return {
        "year_selection": match.get("year_selection"),
        "double_check": bool(match.get("double_check")),
        "edition_start": match.get("edition_start"),
        "source_vintage": match.get("source_vintage"),
        **({"requested_as_of": match["requested_as_of"]} if match.get("requested_as_of") else {}),
    }


def _dated_alias_not_in_force_error(ended: list[dict[str, Any]]) -> dict[str, Any]:
    last = ended[0]
    return {
        "code": "reference_alias_not_in_force",
        "message": (
            "The code is absent from the source edition in force on the requested date; "
            f"it last appeared in {last.get('source_vintage')}, selected until {last.get('valid_to')}."
        ),
        "last_loc_ids": sorted({str(row.get("loc_id") or "") for row in ended if row.get("loc_id")}),
        "last_source_vintage": last.get("source_vintage"),
        "selected_until": last.get("valid_to"),
    }


def _scoped_alias_batchable(system: str, iso3: str, cache: dict[tuple[str, str], bool]) -> bool:
    """True when the single-request path would answer this system by exact graph alias.

    That holds when the country's pinned alias route exists and no direct or
    measured relationship artifact names the system, so the batched alias read
    reaches the same identities as ``resolve_reference``.
    """
    key = (system, iso3)
    if key not in cache:
        from .reference_graph import ReferenceRouteUnavailable, exact_alias_system_route_available

        try:
            routed = bool(iso3) and exact_alias_system_route_available(system, iso3)
        except ReferenceRouteUnavailable:
            routed = False
        related = routed and any(
            record.get("execution_strategy") in {"direct_relationship_artifact", "measured_relationship_artifact"}
            and system in {str(record.get("source_system") or ""), str(record.get("target_system") or "")}
            for record in _catalog_crosswalks(country_scope=iso3)
        )
        cache[key] = routed and not related
    return cache[key]


def resolve_references_batch(requests: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Resolve reference requests with one lookup per shared identity source.

    Census GEOIDs are matched together against the admin identity spine.
    Homogeneous family-to-admin crosswalk work is also coalesced. Other direct,
    alias, historical, and family-to-family requests retain their established
    single-request paths.
    """
    from .graph_name_lookup import name_batch
    with name_batch((str(req.get("country_hint") or req.get("iso3") or "").strip().upper(),
                     str(req.get("value") or "").strip())
                    for req in requests if _normalize_system(req.get("from_system")) == ADMIN_SYSTEM):
        return _resolve_reference_rows(requests)


def _resolve_reference_rows(requests):
    results: list[dict[str, Any] | None] = [None] * len(requests)
    requests = [_postal_request(request) for request in requests]
    groups: dict[tuple[Any, ...], list[tuple[int, dict[str, Any]]]] = {}
    census_candidates: list[tuple[int, dict[str, Any], str, str | None, str | None]] = []
    global_admin0_candidates: list[tuple[int, dict[str, Any], str]] = []
    un_m49_candidates: list[tuple[int, dict[str, Any], str]] = []
    external_groups: dict[tuple[Any, ...], list[tuple[int, dict[str, Any], str]]] = {}
    native_admin_groups: dict[str, list[tuple[int, dict[str, Any], str]]] = {}
    unscoped_alias_groups: dict[tuple[str, str | None], list[tuple[int, dict[str, Any], str]]] = {}
    # Country-scoped exact alias systems with no relationship artifact join the
    # same batched alias read instead of one routed identity lookup per value.
    scoped_alias_groups: dict[tuple[str, str, str | None], list[tuple[int, dict[str, Any], str]]] = {}
    scoped_alias_admitted: dict[tuple[str, str], bool] = {}
    direct_ids: list[tuple[int, str, str]] = []
    for index, request in enumerate(requests):
        if request.get("to_system"):
            results[index] = convert_reference(**request)
            continue
        if date_error := _static_code_date_error(request.get("from_system"), request.get("value"), request.get("as_of")):
            results[index] = date_error
            continue
        system = _normalize_system(request.get("from_system"))
        if system in {LOC_ID_SYSTEM, "admin_local", "admin_geometry"}:
            text = str(request.get("value") or "").strip()
            if text:
                direct_ids.append((index, system, text))
            else:
                results[index] = resolve_reference(**request)
            continue
        if system == ADMIN_SYSTEM:
            results[index] = resolve_reference(**request)
            continue
        if system == "us_census_geoid":
            from .reference_identification import census_geoid_level, census_geoid_to_loc_id, invalid_census_geoid_message

            value = str(request.get("value") or "").strip()
            loc_id = census_geoid_to_loc_id(value)
            if loc_id and (loc_id.startswith("USA-CT-") or request.get("as_of") is not None):
                results[index] = resolve_reference(**request)
                continue
            census_candidates.append((index, request, value, loc_id, census_geoid_level(value)))
            continue
        if system == "geoboundaries.code":
            value = str(request.get("value") or "").strip()
            global_admin0_candidates.append((index, request, value))
            continue
        if system == "un.m49":
            value = str(request.get("value") or "").strip()
            un_m49_candidates.append((index, request, value))
            continue
        if system == "admin.native_id":
            country = str(request.get("iso3") or "").strip().upper()
            value = str(request.get("value") or "").strip()
            value = _normalize_source_loc_id(system, value, country)
            native_admin_groups.setdefault(country, []).append((index, request, value))
            continue
        if get_external_adapter(system):
            key = (
                system,
                str(request.get("country_hint") or request.get("iso3") or "").strip().upper(),
                str(request.get("source_release") or "").strip(),
                str(request.get("internal_release") or "").strip(),
                request.get("limit", 10),
            )
            external_groups.setdefault(key, []).append(
                (index, request, str(request.get("value") or "").strip())
            )
            continue
        requested_country = str(request.get("iso3") or "").strip().upper()
        if not requested_country:
            requested_country = _unique_catalog_country_for_reference_system(system) or ""
        if not requested_country:
            # Dataset identification may deliberately return no single country
            # for a global column (for example, ISO/geoBoundaries Admin0
            # codes). Resolve those exact graph aliases in one batched scan;
            # never invent a USA scope in the transport layer.
            value = str(request.get("value") or "").strip()
            unscoped_alias_groups.setdefault((system, request.get("as_of")), []).append((index, request, value))
            continue
        level = admin_level_name(request.get("target_admin_level") or "admin_2")
        iso3 = requested_country
        artifact = _first_crosswalk_artifact(
            source_family=system,
            target_admin_level=level,
            iso3=iso3,
            relationship_vintage=request.get("relationship_vintage"),
        )
        if not artifact:
            if _scoped_alias_batchable(system, iso3, scoped_alias_admitted):
                value = _normalize_source_loc_id(system, str(request.get("value") or "").strip(), iso3)
                scoped_alias_groups.setdefault((system, iso3, request.get("as_of")), []).append((index, request, value))
                continue
            results[index] = resolve_reference(**request)
            continue
        key = (
            system,
            level,
            iso3,
            str(_catalog_crosswalk_path(artifact) or ""),
            request.get("min_share"),
            int(request.get("limit") or 10),
        )
        groups.setdefault(key, []).append((index, request))

    if direct_ids:
        # Use the same ordered alias and existence reads as the geometry tools.
        # Canonical graph hits need no geometry access.
        resolutions = resolve_loc_id_inputs([text for _, _, text in direct_ids])
        pending = [r.get("loc_id") or canonicalize_loc_id(text)
                   for (_, _, text), r in zip(direct_ids, resolutions, strict=True)
                   if r.get("ok") and r.get("status") != "canonical"]
        verified = verify_loc_ids(pending) if pending else set()
        for (index, system, text), resolution in zip(direct_ids, resolutions, strict=True):
            results[index] = _clean_json(_direct_loc_id_result(
                text, request_system=system, resolution=resolution, verified=verified,
            ))

    if external_groups:
        # Identity bridges are already partitioned by system/release/country.
        # Query all requested identifiers in a group together instead of
        # reopening the same bridge partition once per conversion row.
        for (system, country, source_release, internal_release, limit), members in external_groups.items():
            adapter = get_external_adapter(system)
            requested = list(dict.fromkeys(text for _index, _request, text in members if text))
            try:
                by_value = lookup_external_edges_batch(
                    system,
                    requested,
                    source_release=source_release or None,
                    internal_release=internal_release or None,
                    country_scope=country or None,
                )
            except ExternalReferenceUnavailable:
                for index, request, _text in members:
                    results[index] = {"ok": False, "from_system": system, "input": request.get("value"),
                                      "error": _external_route_error(system)}
                continue
            if adapter is None or by_value is None:
                for index, request, _text in members:
                    results[index] = resolve_reference(**request)
                continue
            for index, request, text in members:
                if not text:
                    results[index] = resolve_reference(**request)
                    continue
                payload = _external_reference_payload(
                    adapter, request.get("value"), text, by_value.get(text, []), limit=limit,
                )
                if system == GERS_SYSTEM:
                    payload.setdefault("admin_level", payload.get("source_level"))
                    payload.setdefault("overture_subtype", payload.get("external_subtype"))
                    payload.setdefault("overture_release", payload.get("source_release"))
                    payload.setdefault("spine_vintage", payload.get("internal_release"))
                results[index] = _clean_json(payload)

    if census_candidates:
        from .admin_spine_query import cached_shallow_identity_rows, load_rows_by_loc_ids

        candidate_ids = list(dict.fromkeys(
            loc_id for _, _, _, loc_id, _ in census_candidates if loc_id
        ))
        maximum_level = max(
            (int(str(level).replace("admin_", "")) for _, _, _, loc_id, level in census_candidates if loc_id and level),
            default=0,
        )
        cached = (
            cached_shallow_identity_rows(
                "USA", candidate_ids, maximum_level=maximum_level, columns=["admin_level"]
            )
            if maximum_level <= 2
            else None
        )
        identity_rows = cached if cached is not None else load_rows_by_loc_ids(
            "USA", candidate_ids, columns=["admin_level"]
        )
        matched_ids = {
            str(value)
            for value in identity_rows.get("loc_id", [])
            if value
        }
        from .reference_graph import identities
        missing = [loc for _, _, _, loc, level in census_candidates
                   if loc and loc not in matched_ids and level in {"admin_2", "admin_3"}]
        retired = {row["loc_id"]: row["valid_to"] for row in identities(missing) if row.get("valid_to")}
        for index, request, value, loc_id, level in census_candidates:
            if loc_id in retired:
                results[index] = _retired_geoid("us_census_geoid", value, loc_id, level, retired[loc_id])
                continue
            if loc_id and loc_id in matched_ids:
                results[index] = {
                    "ok": True,
                    "from_system": "us_census_geoid",
                    "input": request.get("value"),
                    "normalized_input": value,
                    "resolved_loc_id": loc_id,
                    "resolved_family": "admin_boundary",
                    "admin_level": level,
                    "match_type": "admin_spine_exact",
                    "source_vintage": "census_2020",
                }
            else:
                results[index] = {
                    "ok": False,
                    "from_system": "us_census_geoid",
                    "input": request.get("value"),
                    "normalized_input": value,
                    "error": {
                        "code": "admin_spine_match_not_found" if loc_id else "invalid_census_geoid",
                        "message": "identifier did not match the selected country admin spine" if loc_id else invalid_census_geoid_message(value),
                    },
                }

    if global_admin0_candidates or un_m49_candidates:
        from .global_admin0_query import load_global_admin0_identities

        m49_mapping = load_un_m49_to_iso3()
        m49_targets = [m49_mapping.get(str(int(value))) for _, _, value in un_m49_candidates
                       if re.fullmatch(r"[0-9]{1,3}", value)]
        values = list(dict.fromkeys(
            [load_country_code_aliases().get(value.upper(), value.upper())
             for _, _, value in global_admin0_candidates if value]
            + [target for target in m49_targets if target]
        ))
        identities = load_global_admin0_identities(values)
        if identities is None:
            for index, request, value in un_m49_candidates:
                results[index] = _clean_json(_global_admin0_identity_result(value, None, system="un.m49"))
            # MCP_UPGRADE_REMOVE: local layout without the compact identity
            # index retains the graph route. Delete when all supported local
            # and hosted layouts require the published compact identity index.
            for index, request, value in global_admin0_candidates:
                unscoped_alias_groups.setdefault(("geoboundaries.code", None), []).append(
                    (index, request, value)
                )
        else:
            for index, request, value in global_admin0_candidates:
                normalized = load_country_code_aliases().get(value.upper(), value.upper())
                results[index] = _clean_json(
                    _global_admin0_identity_result(value, identities.get(normalized))
                )
            for index, request, value in un_m49_candidates:
                key = str(int(value)) if re.fullmatch(r"[0-9]{1,3}", value) else ""
                target = m49_mapping.get(key)
                results[index] = _clean_json(_global_admin0_identity_result(
                    value, identities.get(target) if target else None,
                    system="un.m49", resolved_code=target,
                ))

    if native_admin_groups:
        from .admin_spine_query import load_route_rows_by_loc_ids
        from .reference_graph import identify_aliases

        for country, members in native_admin_groups.items():
            values = list(dict.fromkeys(value for _, _, value in members if value))
            padding = native_padding_candidates(country, values)
            aliases = identify_aliases(
                list(dict.fromkeys([*values, *padding.values()])),
                iso3=country or None,
                reference_system="admin.native_id",
                limit=max(500, (len(values) + len(padding)) * 10),
            )
            by_value: dict[str, list[dict[str, Any]]] = {}
            for alias in aliases:
                if str(alias.get("reference_system") or "").lower() != "admin.native_id":
                    continue
                by_value.setdefault(str(alias.get("external_id") or ""), []).append(alias)
            candidate_ids = list(dict.fromkeys(
                str(alias.get("loc_id") or "")
                for matches in by_value.values()
                for alias in matches
                if alias.get("loc_id")
            ))
            route_frame = load_route_rows_by_loc_ids(country, candidate_ids)
            identity_by_id = {
                str(row.get("loc_id") or ""): row
                for row in route_frame.to_dict("records")
                if row.get("loc_id")
            }
            for index, request, value in members:
                if value in padding and by_value.get(padding[value]):
                    results[index] = _padding_error(value, padding[value])
                    continue
                # target_admin_level describes the destination. Applying its
                # default to source IDs discarded municipalities in batches.
                hint = request.get("admin_level_hint")
                matches = [
                    alias for alias in by_value.get(value, [])
                    if str(alias.get("loc_id") or "") in identity_by_id
                    and (hint is None or admin_level_name(identity_by_id[str(alias["loc_id"])]["admin_level"])
                         == admin_level_name(hint))
                ]
                if len(matches) == 1:
                    loc_id = str(matches[0].get("loc_id") or "")
                    node = identity_by_id[loc_id]
                    results[index] = {
                        "ok": True,
                        "from_system": "admin.native_id",
                        "input": request.get("value"),
                        "normalized_input": value,
                        "resolved_loc_id": loc_id,
                        "resolved_family": "admin_boundary",
                        "admin_level": admin_level_name(node.get("admin_level")),
                        "match_type": "admin_spine_exact",
                        **({"regional_key": matches[0]["regional_key"], "code_type": "AGS derived from ARS"}
                           if matches[0].get("regional_key") else {}),
                    }
                else:
                    results[index] = {
                        "ok": False,
                        "from_system": "admin.native_id",
                        "input": request.get("value"),
                        "normalized_input": value,
                        "error": {
                            "code": "admin_spine_match_ambiguous" if len(matches) > 1 else "admin_spine_match_not_found",
                            "message": "identifier matched more than one admin-spine identity" if len(matches) > 1 else "identifier did not match the selected country admin spine",
                        },
                    }

    if unscoped_alias_groups or scoped_alias_groups:
        from .reference_graph import identify_aliases, identities

        alias_groups = [((system, None, as_of), members)
                        for (system, as_of), members in unscoped_alias_groups.items()]
        alias_groups += list(scoped_alias_groups.items())
        for (system, alias_country, as_of), members in alias_groups:
            values = list(dict.fromkeys(value for _, _, value in members if value))
            aliases = identify_aliases(
                values,
                iso3=alias_country,
                reference_system=system,
                limit=max(500, len(values) * 10),
                as_of=as_of,
            )
            by_value: dict[str, list[dict[str, Any]]] = {}
            ended_by_value: dict[str, list[dict[str, Any]]] = {}
            for alias in aliases:
                if str(alias.get("reference_system") or "").lower() != system:
                    continue
                target = ended_by_value if alias.get("in_force") is False else by_value
                target.setdefault(str(alias.get("external_id") or ""), []).append(alias)
            candidate_ids = list(dict.fromkeys(
                str(alias.get("loc_id") or "")
                for matches in by_value.values()
                for alias in matches
                if alias.get("loc_id")
            ))
            identity_by_id = {
                str(row.get("loc_id") or ""): row
                for row in identities(candidate_ids)
                if isinstance(row, dict) and row.get("loc_id")
            }
            for index, request, value in members:
                if as_of is not None and any("in_force" not in a for a in by_value.get(value, [])):
                    results[index] = _unsupported_date(system, value, as_of)
                    continue
                matches = [
                    alias for alias in by_value.get(value, [])
                    if str(alias.get("loc_id") or "") in identity_by_id
                ]
                loc_ids = list(dict.fromkeys(str(alias.get("loc_id") or "") for alias in matches))
                if len(loc_ids) == 1:
                    loc_id = loc_ids[0]
                    node = identity_by_id[loc_id]
                    results[index] = {
                        "ok": True,
                        "from_system": system,
                        "input": request.get("value"),
                        "normalized_input": value,
                        "resolved_loc_id": loc_id,
                        "resolved_family": node.get("family") or classify_loc_id_family(loc_id),
                        "admin_level": admin_level_name(node.get("admin_level")),
                        "match_type": "reference_graph_alias",
                        **_dated_alias_fields(matches[0]),
                    }
                elif not loc_ids and ended_by_value.get(value):
                    results[index] = {
                        "ok": False,
                        "from_system": system,
                        "input": request.get("value"),
                        "normalized_input": value,
                        "error": _dated_alias_not_in_force_error(ended_by_value[value]),
                    }
                else:
                    results[index] = {
                        "ok": False,
                        "from_system": system,
                        "input": request.get("value"),
                        "normalized_input": value,
                        "error": {
                            "code": "reference_alias_ambiguous" if len(loc_ids) > 1 else "reference_alias_not_found",
                            "message": "identifier matched more than one maintained identity" if len(loc_ids) > 1 else "identifier did not match the maintained identity graph",
                        },
                    }
    for (system, level, iso3, artifact_path, min_share, limit), members in groups.items():
        normalized = [
            _normalize_source_loc_id(system, str(request.get("value") or "").strip(), iso3)
            for _, request in members
        ]
        batched = resolve_family_ids_to_admin(
            normalized,
            source_family=system,
            target_admin_level=level,
            iso3=iso3,
            crosswalk_path=Path(artifact_path),
            min_source_area_share=min_share,
            limit=limit,
        )
        for (index, request), source_loc_id in zip(members, normalized):
            crosswalk_result = batched.get(source_loc_id) or {}
            primary = crosswalk_result.get("primary_match") or {}
            results[index] = _clean_json({
                "ok": bool(crosswalk_result.get("ok")),
                "from_system": system,
                "input": request.get("value"),
                "normalized_input": source_loc_id,
                "resolved_loc_id": primary.get("match_loc_id"),
                "resolved_family": "admin_boundary" if primary.get("match_loc_id") else None,
                "match_type": "crosswalk_overlap",
                "crosswalk": {
                    "artifact_path": str(Path(artifact_path).relative_to(DATA_ROOT)).replace("\\", "/") if artifact_path else None,
                    "relationship_vintage": (primary or {}).get("relationship_vintage"),
                    "target_admin_level": level,
                },
                "primary_match": primary,
                "matches": crosswalk_result.get("overlaps") or [],
                "match_count": crosswalk_result.get("overlap_count") or 0,
                "error": crosswalk_result.get("error"),
            })
    return [result or {"ok": False, "error": "batch resolution produced no result"} for result in results]


def _external_edge_reference(system: str, edge: Any) -> dict[str, Any]:
    from bridge_tools_shared import bridge_edge

    evidence = bridge_edge(edge_dict(edge), system=system)
    return {
        "system": system,
        "value": edge.external_id,
        "name": edge.external_name,
        "role": edge.relationship_type,
        "is_identity_equivalence": edge.is_equivalence,
        "is_primary": edge.is_primary,
        "source_release": edge.source_release,
        "internal_release": edge.internal_release,
        "country": edge.country,
        "source_level": edge.source_level,
        "external_subtype": edge.external_subtype,
        "edge_id": edge.edge_id,
        "partition_id": edge.partition_id,
        "bridge_generation_id": edge.bridge_generation_id,
        "edge_content_hash": edge.edge_content_hash,
        "identity_confidence": edge.identity_confidence,
        "geometry_confidence": edge.geometry_confidence,
        "loc_area_share": evidence["loc_area_share"],
        "external_area_share": evidence["external_area_share"],
        "area_overlap_status": evidence["area_overlap_status"],
    }


def loc_id_references(
    loc_id: str,
    *,
    systems: list[str] | None = None,
    iso3: str | None = None,
    target_admin_level: int | str | None = None,
    min_share: float | None = None,
    limit_per_system: int | None = 10,
    source_release: str | None = None,
    internal_release: str | None = None,
) -> dict[str, Any]:
    """Return known references that point at a ``loc_id``."""
    resolution = resolve_loc_id_input(loc_id)
    if not resolution.get("ok"):
        return _public_alias_error(resolution)
    canonical = str(resolution.get("loc_id") or canonicalize_loc_id(loc_id))
    family = classify_loc_id_family(canonical)
    try:
        from .reference_graph import identity as graph_identity

        family = (graph_identity(canonical) or {}).get("family") or family
    except Exception:
        pass
    requested = {_normalize_system(system) for system in systems or [] if str(system or "").strip()}
    references: list[dict[str, Any]] = [
        {"system": LOC_ID_SYSTEM, "value": canonical, "role": "reserve", "family": family},
    ]
    geometry_id = translate_loc_id_to_geometry_id(canonical)
    local_id = translate_geometry_id_to_local_id(canonical)
    if geometry_id and geometry_id != canonical:
        references.append({"system": "admin_geometry", "value": geometry_id, "role": "geometry_join_id"})
    for legacy_geometry_id in legacy_geometry_ids_for_local_id(canonical):
        references.append({"system": "legacy_admin_geometry", "value": legacy_geometry_id, "role": "accepted_storage_alias"})
    if local_id and local_id != canonical:
        references.append({"system": "admin_local", "value": local_id, "role": "preferred_local_id"})

    inferred_level = infer_admin_level_from_loc_id(canonical)
    level = admin_level_name(target_admin_level if target_admin_level not in (None, "") else inferred_level)
    # The reserve id is authoritative for its own country. `iso3` retains a
    # historical USA default for crosswalk calls and must not filter a CAN/BRA
    # reverse external-reference lookup out of existence.
    loc_country = canonical.split("-", 1)[0] if "-" in canonical else ""
    country = str(loc_country or iso3 or "").strip().upper()
    selected_postal_system = next((
        row for row in load_geometry_catalog().get("reference_systems") or []
        if isinstance(row, dict) and row.get("system") == "overlay_zcta"
        and row.get("country_code") == country and row.get("callable") is True
        and row.get("publication_status") == "published"
        and row.get("graph_family_id") == "postal_area"
        and row.get("graph_loc_id_prefixes")
    ), None) if requested == {"overlay_zcta"} else None
    # Several published systems share the electoral graph family. Bind the
    # requested chamber or Congress before ranking and limiting amendments.
    electoral_editions = {
        "congressional_district_119": ("census_tiger_2025_congressional_districts_119",),
        "state_leg_lower_2024": ("census_tiger_2025_state_legislative_lower",
                                 "census_tiger_geopackage_2026_lower_districts"),
        "state_leg_upper_2024": ("census_tiger_2025_state_legislative_upper",
                                 "census_tiger_geopackage_2026_upper_districts"),
    }
    electoral_edition = (electoral_editions.get(next(iter(requested)))
                         if country == "USA" and len(requested) == 1 else None)
    for adapter in admitted_external_adapters():
        if requested and adapter.system not in requested:
            continue
        try:
            edges = lookup_loc_id_edges(
                adapter.system,
                canonical,
                country_scope=country or None,
                source_release=source_release,
                internal_release=internal_release,
                limit=limit_per_system,
            )
        except ExternalReferenceUnavailable:
            return {"ok": False, "loc_id": canonical, "references": references,
                    "error": _external_route_error(adapter.system)}
        for edge in edges:
            references.append(_external_edge_reference(adapter.system, edge))
    selected_crosswalk = False
    # Selected graph family determines Admin crosswalk eligibility. Non-Admin IDs can
    # resemble nested Admin IDs and must not scan unrelated country crosswalks.
    if not selected_postal_system and (family in {"admin_local", "admin_geometry"} or family.startswith("admin_")):
        for artifact in _crosswalk_artifacts(target_admin_level=level, iso3=country or None):
            source = str(artifact.get("source_family") or "").strip()
            if get_external_adapter(source):
                continue
            source_names = _crosswalk_source_names(artifact)
            requested_names = sorted(requested & source_names)
            if requested and not requested_names:
                continue
            if requested_names:
                selected_crosswalk = True
            output_system = requested_names[0] if requested_names else source
            result = resolve_admin_to_family(
                canonical,
                source_family=source,
                target_admin_level=level,
                iso3=country or "USA",
                crosswalk_path=_catalog_crosswalk_path(artifact),
                min_target_area_share=min_share,
                limit=limit_per_system,
            )
            for overlap in result.get("overlaps") or []:
                source_ref = overlap.get("source") or {}
                references.append({
                    "system": output_system,
                    "crosswalk_source_system": source,
                    "value": source_ref.get("loc_id"),
                    "name": source_ref.get("name"),
                    "role": "crosswalk_overlap",
                    "relationship_vintage": overlap.get("relationship_vintage"),
                    "match_share": overlap.get("match_share"),
                    "match_share_denominator": "intermediate_admin_area",
                    "measured_against_loc_id": canonical,
                    "source_area_share": overlap.get("source_area_share"),
                    "target_area_share": overlap.get("target_area_share"),
                    "intersection_area": overlap.get("intersection_area"),
                    "match_rank": overlap.get("match_rank"),
                    "is_primary": overlap.get("is_primary"),
                })
    if selected_crosswalk:
        references = [ref for ref in references if ref.get("system") in requested or ref.get("system") == LOC_ID_SYSTEM]
        return _clean_json(_attach_public_alias_resolution(
            {"ok": bool(canonical), "loc_id": canonical, "family": family,
             "references": references, "reference_count": len(references)}, resolution,
        ))
    # A public reference system can name a graph family differently (for
    # example, a published postal system backed by the postal-area family).
    # Resolve that mapping from the selected catalog before routing edges.
    graph_family_to_system = {system: system for system in requested}
    graph_system_prefixes: dict[str, tuple[str, ...]] = {}
    if requested:
        for item in load_geometry_catalog().get("reference_systems") or []:
            if not isinstance(item, dict):
                continue
            system = _normalize_system(item.get("system"))
            if (system not in requested or item.get("callable") is not True
                    or item.get("publication_status") != "published"
                    or str(item.get("country_code") or "").upper() != country):
                continue
            graph_family = str(item.get("graph_family_id") or item.get("family_id") or "").strip()
            if graph_family:
                graph_family_to_system[graph_family] = system
            prefixes = tuple(str(value) for value in item.get("graph_loc_id_prefixes") or [] if value)
            if prefixes:
                graph_system_prefixes[system] = prefixes
    try:
        from .reference_graph import aliases_for_loc_id, relationships_for_loc_id

        # A measured place/Admin-to-ZCTA conversion uses the relationship
        # index directly. ZCTA identities can still have exact postal aliases.
        alias_rows = [] if (selected_postal_system and family != "postal_area") or electoral_edition else aliases_for_loc_id(
            canonical, limit=limit_per_system or 10, systems=requested if requested else None,
        )
        for alias in alias_rows:
            system = str(alias.get("reference_system") or "").strip()
            if get_external_adapter(system):
                continue
            if requested and system not in requested:
                continue
            references.append({
                "system": system,
                "value": alias.get("external_id"),
                "role": alias.get("alias_type") or "reference_graph_alias",
                "source_system": alias.get("source_system"),
                "source_vintage": alias.get("source_vintage"),
            })
        graph_limit = _conversion_limit(int(limit_per_system or 10) * 10)
        ranked_read = {}
        if selected_postal_system or electoral_edition:
            graph_limit = max(1, int(limit_per_system or 10))
            ranked_read = {
                "counterpart_prefixes": tuple((selected_postal_system or {}).get("graph_loc_id_prefixes") or ()),
                "counterpart_edition": electoral_edition,
                "rank_overlap": True,
                "min_overlap_share": min_share,
            }
        graph_system_counts: dict[str, int] = {}
        graph_system_matches: dict[str, list[dict[str, Any]]] = {}
        for reference in references:
            system = str(reference.get("system") or "")
            graph_system_counts[system] = graph_system_counts.get(system, 0) + 1
        for edge in relationships_for_loc_id(
            canonical, limit=graph_limit,
            counterpart_families=({"postal_area"} if selected_postal_system else
                                  {"electoral_district"} if electoral_edition else
                                  set(graph_family_to_system) if requested else None),
            **ranked_read,
        ):
            outgoing = str(edge.get("source_loc_id") or "") == canonical
            graph_family = str(edge.get("target_family") if outgoing else edge.get("source_family") or "").strip()
            system = graph_family_to_system.get(graph_family, graph_family)
            target_loc_id = str(edge.get("target_loc_id") if outgoing else edge.get("source_loc_id") or "")
            prefixes = graph_system_prefixes.get(system)
            if prefixes and not target_loc_id.startswith(prefixes):
                continue
            if get_external_adapter(system):
                continue
            if requested and system not in requested:
                continue
            if graph_system_counts.get(system, 0) >= max(1, int(limit_per_system or 10)):
                continue
            graph_system_counts[system] = graph_system_counts.get(system, 0) + 1
            graph_reference = {
                "system": system,
                "value": edge.get("target_loc_id") if outgoing else edge.get("source_loc_id"),
                "name": edge.get("target_name") if outgoing else edge.get("source_name"),
                "role": edge.get("relationship_type"),
                "relationship_id": edge.get("relationship_id"),
                "direction": "outgoing" if outgoing else "incoming",
                "relationship_subtype": edge.get("relationship_subtype"),
                "relationship_vintage": edge.get("relationship_vintage"),
                "valid_from": edge.get("valid_from"),
                "valid_to": edge.get("valid_to"),
                "source_area_share": edge.get("source_area_share"),
                "target_area_share": edge.get("target_area_share"),
                "is_primary": edge.get("is_primary"),
                "method": edge.get("method"),
                "authority": edge.get("authority"),
            }
            references.append(graph_reference)
            if system in graph_system_prefixes:
                graph_system_matches.setdefault(system, []).append(graph_reference)
        # The graph's primary flag is scoped to a graph family. Several public
        # systems can share that family, so select a primary within each
        # prefix-scoped public system when the family primary belongs elsewhere.
        for matches in graph_system_matches.values():
            if matches and not any(item.get("is_primary") is True for item in matches):
                best = max(matches, key=lambda item: (
                    float((item.get("source_area_share") if item.get("direction") == "outgoing"
                           else item.get("target_area_share")) or 0),
                    str(item.get("value") or ""),
                ))
                best["is_primary"] = True
    except Exception:
        pass
    if requested:
        references = [ref for ref in references if ref.get("system") in requested or ref.get("system") == LOC_ID_SYSTEM]
    return _clean_json(_attach_public_alias_resolution(
        {"ok": bool(canonical), "loc_id": canonical, "family": family, "references": references, "reference_count": len(references)},
        resolution,
    ))


def reference_source_admission_error(from_system: str, iso3: str) -> dict[str, str] | None:
    """Share selected source admission between conversion and its discovery handoff."""
    source = _normalize_system(_postal_input(from_system, "", iso3)[0])
    known_sources = {
        LOC_ID_SYSTEM, "admin_local", "admin_geometry", "admin.native_id",
        ADMIN_SYSTEM, "us_census_geoid", "geoboundaries.code", "un.m49",
        "historical_country", "water_body", "marine_eez", "regional_base",
    }
    if source in known_sources or get_external_adapter(source):
        return None
    known_sources.update(
        _normalize_system(item.get("system"))
        for item in load_country_geometry_catalog(str(iso3 or "").upper()).get("reference_systems") or []
        if isinstance(item, dict) and item.get("callable") is True
    )
    if source in known_sources:
        return None
    country = str(iso3 or "").strip().upper()
    if country:
        from .reference_graph import ReferenceRouteUnavailable, exact_alias_system_route_available

        try:
            if exact_alias_system_route_available(source, country):
                return None
        except ReferenceRouteUnavailable:
            return {"code": "reference_route_unavailable",
                    "message": f"The selected exact alias route is unavailable for {country}; retry after its graph index is restored."}
    return {"code": "unsupported_source_system",
            "message": f"{source} is not a published source system in {iso3}."}


def _source_conversion_error(resolved: dict[str, Any]) -> dict[str, Any]:
    """Preserve typed source failures and distinguish ambiguous names from misses."""
    error = resolved.get("error")
    if isinstance(error, dict):
        return dict(error)
    return {
        "code": "reference_ambiguous" if resolved.get("candidates") else "reference_not_found",
        "message": str(error or "source reference did not resolve to loc_id"),
    }


def _zcta_counties(resolved, target, limit, min_share, as_of, vintage):
    from .loc_id_graph_info import graph_info_items
    from .reference_identification import US_STATE_FIPS_TO_ABBR

    zcta = resolved["resolved_loc_id"]
    base = {"from": resolved, "loc_id": zcta, "to_system": target, "results": [], "ok": False}
    when = datetime.fromisoformat(str(as_of)).date() if as_of else None
    info = graph_info_items([zcta], connection_group="overlaps", connection_family="admin_2",
                            min_overlap_share=float(min_share or 0), as_of=when)[0]
    if info.get("error"):
        return {**base, "error": info["error"]}
    state_codes = {abbr: code for code, abbr in US_STATE_FIPS_TO_ABBR.items()}
    rows = []
    for edge in info.get("connections", []):
        if vintage and edge.get("relationship_vintage") != vintage:
            continue
        county = edge.get("loc_id", "")
        match = re.fullmatch(r"USA-([A-Z]{2})-([0-9]{3})", county)
        if not match or match[1] not in state_codes:
            return {**base, "error": {"code": "reference_route_unavailable",
                                      "message": "County overlap lacks a verified county identifier."}}
        geoid = state_codes[match[1]] + match[2]
        rows.append({"system": target, "value": geoid if target == "us_census_geoid" else county,
                     "loc_id": county, "name": edge.get("name"), "geoid": geoid,
                     "share_of_zcta_area": edge.get("share_of_queried_place"),
                     "relationship_vintage": edge.get("relationship_vintage")})
    if not rows:
        return {**base, "error": {"code": "no_county_overlaps",
                                  "message": "No matching county overlaps for this Census ZIP area and filters."}}
    cap = max(1, int(limit or 10))
    truncated = bool(info.get("has_more") or len(rows) > cap or info.get("connection_order") == "graph_index_prefix")
    return _clean_json({**base, "ok": True, "results": rows[:cap], "truncated": truncated,
                        "share_basis": "Fraction of ZCTA area, not population or postal deliveries.",
                        **({"warning": "Partial county list. Use get_loc_id_info with admin_2 overlaps for pagination."}
                           if truncated else {})})


def _loc_id_conversion(target: str, loc_id: str, resolved: dict[str, Any]) -> dict[str, Any]:
    row = {"system": target, "value": loc_id}
    if loc_id.startswith("FRA-PLACE-") and ".commune_code" in str(resolved.get("from_system")):
        resolved = {**resolved, "scope_note": "This is a place record. For the administrative boundary, look up the same INSEE code as admin.native_id with iso3 FRA."}
    if resolved.get("query_layout") == "global_admin0_catalog" and resolved.get("name"):
        row["name"] = resolved["name"]
    return _clean_json({"ok": True, "from": resolved, "to_system": target, "results": [row]})


def _bridge_target_filters(
    resolved: dict[str, Any], target: str, loc_id: str, iso3: str | None,
    source_release: str | None, internal_release: str | None,
) -> tuple[str | None, str | None, str | None]:
    country = loc_id.split("-", 1)[0] if "-" in loc_id else str(iso3 or "").strip().upper()
    if resolved.get("match_type") == "exact_identifier_equivalence":
        country = resolved.get("country") or country
        if resolved.get("from_system") != target:
            source_release = None
            internal_release = internal_release or resolved.get("internal_release")
    return country or None, source_release or None, internal_release or None


def _dated_conversion_guard(convert):
    from functools import wraps

    @wraps(convert)
    def checked(**request):
        return _check_conversion_date(request, convert(**request))
    return checked


@_dated_conversion_guard
def convert_reference(
    *,
    from_system: str,
    value: str,
    to_system: str = LOC_ID_SYSTEM,
    iso3: str = "USA",
    target_admin_level: int | str | None = "admin_2",
    relationship_vintage: str | None = None,
    min_share: float | None = None,
    limit: int | None = 10,
    source_release: str | None = None,
    internal_release: str | None = None,
    country_hint: str | None = None,
    admin_level_hint: int | None = None,
    as_of: str | None = None,
    crosswalk_id: str | None = None,
) -> dict[str, Any]:
    """Convert a value from one reference system to another through ``loc_id``."""
    from_system, value = _postal_input(from_system, value, iso3)
    if date_error := _static_code_date_error(from_system, value, as_of):
        return date_error
    source = _normalize_system(from_system)
    target = _conversion_target(to_system, iso3)
    requested_source = str(from_system or "").strip().lower().replace("-", "_").replace(" ", "_")
    known_targets = {LOC_ID_SYSTEM, "admin_local", "admin_geometry", "admin_boundary",
                     "geoboundaries.code", "historical_country", "water_body",
                     "marine_eez", "regional_base", "us_census_geoid"}
    if target not in known_targets and not get_external_adapter(target):
        country = str(iso3 or "").upper()
        country_catalog = load_country_geometry_catalog(country)
        selected_catalog = load_geometry_catalog()
        known_targets.update(
            _normalize_system(item.get("system"))
            for item in country_catalog.get("reference_systems") or []
            if isinstance(item, dict) and item.get("callable") is True
        )
        known_targets.update(
            _normalize_system(item.get("system"))
            for item in selected_catalog.get("reference_systems") or []
            if isinstance(item, dict) and item.get("callable") is True
            and str(item.get("country_code") or "").upper() == country
            and item.get("publication_status") == "published"
        )
        for item in country_catalog.get("crosswalks") or []:
            if isinstance(item, dict) and item.get("callable") is True and item.get("publication_status") == "published":
                known_targets.update(_normalize_system(item.get(key)) for key in ("source_system", "target_system"))
        if target not in known_targets:
            compatibility = {
                system: ("external_code_system" if system == "geoboundaries.code" else
                         "legacy_name" if system.startswith("state_leg_") else "edition_specific")
                for system in known_targets
                if system == "geoboundaries.code" or re.fullmatch(
                    r"(?:state_leg_(?:lower|upper)|cbsa|admin_[0-9]+)_[0-9]{4}", system
                )
            }
            return _clean_json({"ok": False, "from_system": source, "input": value,
                "to_system": target, "results": [], "error": {"code": "unsupported_target_system",
                "message": f"{target} is not a published target system in {iso3}. Choose a system from available_target_systems.",
                "available_target_systems": sorted(known_targets - {""}),
                "compatibility_target_systems": compatibility}})
    postal_resolved = None
    if requested_source in PUBLIC_ZIP_ALIASES and str(iso3 or "").upper() == "USA" and not crosswalk_id:
        postal_resolved = _resolve_us_zcta(value, limit=limit, as_of=as_of)
        if postal_resolved.get("ok"):
            postal_resolved["scope_note"] = (
                "2020 Census ZIP Code Tabulation Area (ZCTA). Postal delivery areas can differ. "
                "Counties can overlap a ZCTA. Area shares are not population shares."
            )
            if target in {"admin_local", "us_census_geoid"}:
                if admin_level_name(target_admin_level or "admin_2") == "admin_2":
                    return _zcta_counties(postal_resolved, target, limit, min_share, as_of, relationship_vintage)
                zcta = postal_resolved["resolved_loc_id"]
                return {"ok": False, "from": postal_resolved, "loc_id": zcta,
                        "to_system": target, "results": [], "error": {
                            "code": "unsupported_target_system",
                            "message": f"{zcta} identifies a Census ZIP area. This conversion has no unique administrative target.",
                            "retry_hint": f"Use get_loc_id_info on {zcta} with connection_group='overlaps' and connection_family='admin_2' for county overlaps by area.",
                        }}
    target_adapter = get_external_adapter(target)
    if source in {LOC_ID_SYSTEM, "admin_local", "admin_geometry"} and target_adapter:
        # A typed identity bridge is already a loc_id <-> external-id index.
        # Do not scan the general crosswalk catalog or reference graph for this
        # explicit reverse lookup: besides adding no evidence, that work can
        # turn a millisecond Parquet predicate into a hosted timeout.
        canonical = canonicalize_loc_id(value)
        loc_country = canonical.split("-", 1)[0] if "-" in canonical else ""
        try:
            if not adapter_available(target_adapter):
                raise ExternalReferenceUnavailable("bridge unavailable")
            edges = lookup_loc_id_edges(
                target_adapter.system,
                canonical,
                country_scope=loc_country or None,
                source_release=source_release,
                internal_release=internal_release,
                limit=limit,
            )
        except ExternalReferenceUnavailable:
            return {"ok": False, "from_system": source, "input": value,
                    "to_system": target_adapter.system, "loc_id": canonical, "results": [],
                    "error": _external_route_error(target_adapter.system)}
        results = [_external_edge_reference(target_adapter.system, edge) for edge in edges]
        if results:
            return _clean_json({
                "ok": True,
                "from": {
                    "ok": True,
                    "from_system": source,
                    "input": value,
                    "resolved_loc_id": canonical,
                    "match_type": "loc_id_bridge_lookup",
                },
                "to_system": target_adapter.system,
                "results": results,
                "loc_id": canonical,
            })
        # Match batch semantics on a miss: distinguish an unknown loc_id from
        # a maintained identity that simply has no admitted bridge row.
        validation = resolve_reference(from_system="loc_id", value=canonical,
                                       iso3=loc_country or iso3)
        if not validation.get("resolved_loc_id"):
            return _clean_json({
                "ok": False, "from": validation, "from_system": source,
                "input": value, "to_system": target_adapter.system,
                "results": [], "loc_id": canonical,
                "error": validation.get("error") or {
                    "code": "loc_id_not_found",
                    "message": "no maintained identity or geometry matches that loc_id",
                },
            })
        return _clean_json({
            "ok": False,
            "from_system": source,
            "input": value,
            "to_system": target_adapter.system,
            "results": [],
            "loc_id": canonical,
            "error": {
                "code": "external_reference_not_found",
                "message": f"no {target_adapter.system} reference is published for that loc_id",
            },
        })
    records = _catalog_crosswalks(country_scope=iso3) if postal_resolved is None else []
    direct_record, _forward, route_error = _direct_crosswalk_route(
        records, source_system=source, target_system=target, crosswalk_id=crosswalk_id,
    )
    if route_error:
        return _clean_json({"ok": False, "from_system": source, "input": value, "to_system": target, "error": route_error})
    if direct_record:
        direct = _direct_crosswalk_matches_batch(
            from_system=source, values=[value], to_system=target, iso3=iso3,
            limit=limit or 10, crosswalk_id=crosswalk_id, catalog_records=records,
        )
        match = direct.get(str(value or "").strip())
        if not match:
            return _clean_json({"ok": False, "from_system": source, "input": value, "to_system": target,
                                "error": {"code": "crosswalk_not_found", "message": "No exact row in the selected crosswalk."}})
        direct_record, direct_results = match
        return _clean_json({
            "ok": True,
            "from_system": _normalize_system(from_system),
            "input": value,
            "to_system": target,
            "loc_id": direct_results[0].get("input_loc_id"),
            "results": direct_results,
            "crosswalk": {
                "crosswalk_id": direct_record.get("crosswalk_id"),
                "relationship_vintage": direct_record.get("relationship_vintage"),
                "cardinality": direct_record.get("cardinality"),
                "lineage": direct_record.get("source_material_identity"),
            },
        })
    source_error = reference_source_admission_error(source, iso3) if postal_resolved is None else None
    if source_error:
        return _clean_json({"ok": False, "from_system": source, "input": value,
                            "to_system": target, "results": [], "error": source_error})
    resolved = postal_resolved if postal_resolved is not None else resolve_reference(
        from_system=from_system,
        value=value,
        iso3=iso3,
        target_admin_level=target_admin_level,
        relationship_vintage=relationship_vintage,
        min_share=min_share,
        limit=limit,
        source_release=source_release,
        internal_release=internal_release,
        country_hint=country_hint,
        admin_level_hint=admin_level_hint,
        as_of=as_of,
    )
    loc_id = resolved.get("resolved_loc_id")
    if not loc_id:
        return _clean_json({"ok": False, "from": resolved, "to_system": target, "error": _source_conversion_error(resolved)})
    if target in {LOC_ID_SYSTEM, "admin_local", "admin_geometry"}:
        return _loc_id_conversion(target, loc_id, resolved)
    if target_adapter and get_external_adapter(source):
        # Each provider has its own release clock. Only the DaedalMap edition
        # spans the two lookups. Preserve all typed target edges, including overlaps.
        country, target_release, edition = _bridge_target_filters(
            resolved, target, loc_id, iso3, source_release, internal_release,
        )
        try:
            by_id = lookup_loc_id_edges_batch(
                target, [loc_id], country_scope=country, source_release=target_release,
                internal_release=edition, limit=limit,
            )
        except ExternalReferenceUnavailable:
            by_id = None
        if by_id is None:
            return {"ok": False, "from": resolved, "to_system": target, "loc_id": loc_id,
                    "results": [], "error": _external_route_error(target)}
        return _conversion_result_from_references(
            resolved, target, loc_id, [_external_edge_reference(target, e) for e in by_id.get(loc_id, [])],
        )
    references = loc_id_references(
        loc_id,
        systems=[target],
        iso3=iso3,
        target_admin_level=target_admin_level,
        min_share=min_share,
        limit_per_system=limit,
        source_release=source_release,
        internal_release=internal_release,
    )
    if references.get("error"):
        return {"ok": False, "from": resolved, "to_system": target, "loc_id": loc_id,
                "results": [], "error": references["error"]}
    results = [ref for ref in references.get("references") or [] if ref.get("system") == target]
    if not results:
        return _clean_json({
            "ok": False,
            "from": resolved,
            "to_system": target,
            "results": [],
            "loc_id": loc_id,
            "error": {
                "code": "unsupported_target_system",
                "message": f"no references found from loc_id to {target}",
            },
        })
    payload = {
        "ok": True,
        "from": resolved,
        "to_system": target,
        "results": results,
        "loc_id": loc_id,
    }
    path = _intermediate_conversion_path(resolved, loc_id, results)
    if path:
        payload["conversion_path"] = path
    return _clean_json(payload)


def convert_references_batch(requests: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [_check_conversion_date(request, result)
            for request, result in zip(requests, _convert_references_batch(requests), strict=True)]


def _convert_references_batch(requests: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Convert many references with grouped source and target crosswalk scans."""
    results: list[dict[str, Any] | None] = [None] * len(requests)
    requests = [_postal_request(request) for request in requests]
    source_requests: list[dict[str, Any]] = []
    source_indexes: list[int] = []
    external_reverse_groups: dict[tuple[Any, ...], list[tuple[int, dict[str, Any], dict[str, Any], str]]] = {}
    direct_groups: dict[tuple[str, str, str, int, str], list[tuple[int, dict[str, Any]]]] = {}

    catalog_by_country: dict[str, list[dict[str, Any]]] = {}
    for index, request in enumerate(requests):
        if date_error := _static_code_date_error(request.get("from_system"), request.get("value"), request.get("as_of")):
            results[index] = date_error
            continue
        from_system = _normalize_system(request.get("from_system"))
        target = _conversion_target(request.get("to_system") or LOC_ID_SYSTEM, request.get("iso3") or "USA")
        requested_source = str(request.get("from_system") or "").strip().lower().replace("-", "_").replace(" ", "_")
        if (requested_source in PUBLIC_ZIP_ALIASES and str(request.get("iso3") or "USA").upper() == "USA"
                and not request.get("crosswalk_id")):
            results[index] = convert_reference(**request)
            continue
        iso3 = str(request.get("iso3") or "USA").strip().upper()
        # Like the single lookup, consult the identity bridge before asking the
        # geometry graph to resolve a detailed-country identifier.
        if (from_system in {LOC_ID_SYSTEM, "admin_local", "admin_geometry"}
                and not request.get("crosswalk_id") and get_external_adapter(target)):
            loc = canonicalize_loc_id(str(request.get("value") or ""))
            if loc:
                resolved = dict(ok=True, from_system=from_system, input=request.get("value"),
                                resolved_loc_id=loc, match_type="loc_id_bridge_lookup")
                filters = _bridge_target_filters(resolved, target, loc, iso3, request.get("source_release"),
                                                request.get("internal_release"))
                key = (target, *filters, int(request.get("limit") or 10))
                external_reverse_groups.setdefault(key, []).append((index, request, resolved, loc))
                continue
        if iso3 not in catalog_by_country:
            catalog_by_country[iso3] = _catalog_crosswalks(country_scope=iso3)
        records = catalog_by_country[iso3]
        selected_id = str(request.get("crosswalk_id") or "").strip()
        direct_record, _forward, route_error = _direct_crosswalk_route(
            records, source_system=from_system, target_system=target, crosswalk_id=selected_id,
        )
        if route_error:
            results[index] = _clean_json({"ok": False, "from_system": from_system,
                                          "input": request.get("value"), "to_system": target,
                                          "error": route_error})
            continue
        if direct_record:
            key = (from_system, target, iso3, int(request.get("limit") or 10), selected_id)
            direct_groups.setdefault(key, []).append((index, request))
            continue
        source_error = reference_source_admission_error(from_system, iso3)
        if source_error:
            results[index] = _clean_json({
                "ok": False, "from_system": from_system, "input": request.get("value"),
                "to_system": target, "results": [], "error": source_error,
            })
            continue
        source_indexes.append(index)
        # Conversion route selectors do not belong to source identity resolution.
        source_requests.append({key: value for key, value in request.items()
                                if key not in {"to_system", "crosswalk_id"}})

    for (from_system, target, iso3, limit, selected_id), members in direct_groups.items():
        direct = _direct_crosswalk_matches_batch(
            from_system=from_system,
            values=[str(request.get("value") or "") for _index, request in members],
            to_system=target,
            iso3=iso3,
            limit=limit,
            crosswalk_id=selected_id,
            catalog_records=catalog_by_country[iso3],
        )
        for index, request in members:
            value = str(request.get("value") or "").strip()
            match = direct.get(value)
            if match:
                record, direct_results = match
                results[index] = _clean_json({
                    "ok": True,
                    "from_system": from_system,
                    "input": request.get("value"),
                    "to_system": target,
                    "loc_id": direct_results[0].get("input_loc_id"),
                    "results": direct_results,
                    "crosswalk": {
                        "crosswalk_id": record.get("crosswalk_id"),
                        "relationship_vintage": record.get("relationship_vintage"),
                        "cardinality": record.get("cardinality"),
                        "lineage": record.get("source_material_identity"),
                    },
                })
                continue
            results[index] = _clean_json({
                "ok": False, "from_system": from_system, "input": request.get("value"), "to_system": target,
                "error": {"code": "crosswalk_not_found", "message": "No exact row in the selected crosswalk."},
            })

    from ..mcp_execution import mark_mcp_stage
    mark_mcp_stage("conversion_source_lookup")
    resolved_sources = resolve_references_batch(source_requests) if source_requests else []
    mark_mcp_stage("conversion_target_lookup")
    reverse_groups: dict[tuple[Any, ...], list[tuple[int, dict[str, Any], dict[str, Any], str]]] = {}
    for index, request, resolved in zip(source_indexes, (requests[i] for i in source_indexes), resolved_sources):
        target = _conversion_target(request.get("to_system") or LOC_ID_SYSTEM, request.get("iso3") or "USA")
        loc_id = str(resolved.get("resolved_loc_id") or "").strip()
        if not loc_id:
            results[index] = _clean_json({
                "ok": False,
                "from": resolved,
                "to_system": target,
                "error": _source_conversion_error(resolved),
            })
            continue
        if target in {LOC_ID_SYSTEM, "admin_local", "admin_geometry"}:
            results[index] = _loc_id_conversion(target, loc_id, resolved)
            continue
        if get_external_adapter(target):
            filters = _bridge_target_filters(
                resolved, target, loc_id, request.get("iso3"), request.get("source_release"),
                request.get("internal_release"),
            )
            key = (target, *filters, int(request.get("limit") or 10))
            external_reverse_groups.setdefault(key, []).append((index, request, resolved, loc_id))
            continue
        level = admin_level_name(request.get("target_admin_level") or "admin_2")
        iso3 = str(request.get("iso3") or "USA").strip().upper()
        artifact = _first_crosswalk_artifact(
            source_family=target,
            target_admin_level=level,
            iso3=iso3,
            relationship_vintage=request.get("relationship_vintage"),
        )
        if not artifact:
            references = loc_id_references(
                loc_id,
                systems=[target],
                iso3=iso3,
                target_admin_level=level,
                min_share=request.get("min_share"),
                limit_per_system=request.get("limit"),
                source_release=request.get("source_release"),
                internal_release=request.get("internal_release"),
            )
            matches = [ref for ref in references.get("references") or [] if ref.get("system") == target]
            results[index] = _conversion_result_from_references(resolved, target, loc_id, matches)
            continue
        key = (
            target,
            level,
            iso3,
            str(_catalog_crosswalk_path(artifact) or ""),
            request.get("min_share"),
            int(request.get("limit") or 10),
        )
        reverse_groups.setdefault(key, []).append((index, request, resolved, loc_id))

    for (target, country, source_release, internal_release, limit), members in external_reverse_groups.items():
        try:
            by_loc_id = lookup_loc_id_edges_batch(
                target,
                [loc_id for _index, _request, _resolved, loc_id in members],
                country_scope=country or None,
                source_release=source_release or None,
                internal_release=internal_release or None,
                limit=limit,
            )
        except ExternalReferenceUnavailable:
            for index, _request, resolved, loc_id in members:
                results[index] = {"ok": False, "from": resolved, "to_system": target,
                                  "loc_id": loc_id, "results": [], "error": _external_route_error(target)}
            continue
        if by_loc_id is None:
            for index, request, _resolved, _loc_id in members:
                results[index] = convert_reference(**request)
            continue
        misses = [(index, loc_id) for index, _, resolved, loc_id in members
                  if resolved.get("match_type") == "loc_id_bridge_lookup" and not by_loc_id.get(loc_id)]
        if misses:
            validations = resolve_references_batch([
                dict(from_system=LOC_ID_SYSTEM, value=loc, iso3=country or "USA") for _, loc in misses
            ])
            for (index, loc), validation in zip(misses, validations):
                if not validation.get("resolved_loc_id"):
                    results[index] = _clean_json({"ok": False, "from": validation, "to_system": target,
                                                  "loc_id": loc, "results": [],
                                                  "error": _source_conversion_error(validation)})
        for index, _request, resolved, loc_id in members:
            if results[index] is not None:
                continue
            references = [
                _external_edge_reference(target, edge)
                for edge in by_loc_id.get(loc_id, [])
            ]
            results[index] = _conversion_result_from_references(resolved, target, loc_id, references)

    for (target, level, iso3, artifact_path, min_share, limit), members in reverse_groups.items():
        loc_ids = [loc_id for _index, _request, _resolved, loc_id in members]
        batched = resolve_admin_ids_to_family(
            loc_ids,
            source_family=target,
            target_admin_level=level,
            iso3=iso3,
            crosswalk_path=Path(artifact_path),
            min_target_area_share=min_share,
            limit=limit,
        )
        for index, _request, resolved, loc_id in members:
            references = []
            for overlap in (batched.get(loc_id) or {}).get("overlaps") or []:
                source_ref = overlap.get("source") or {}
                references.append({
                    "system": target,
                    "crosswalk_source_system": target,
                    "value": source_ref.get("loc_id"),
                    "name": source_ref.get("name"),
                    "role": "crosswalk_overlap",
                    "relationship_vintage": overlap.get("relationship_vintage"),
                    "match_share": overlap.get("match_share"),
                    "match_share_denominator": "intermediate_admin_area",
                    "measured_against_loc_id": loc_id,
                    "source_area_share": overlap.get("source_area_share"),
                    "target_area_share": overlap.get("target_area_share"),
                    "intersection_area": overlap.get("intersection_area"),
                    "match_rank": overlap.get("match_rank"),
                    "is_primary": overlap.get("is_primary"),
                })
            results[index] = _conversion_result_from_references(resolved, target, loc_id, references)
    return [result or {"ok": False, "error": "batch conversion produced no result"} for result in results]


def _intermediate_conversion_path(
    resolved: dict[str, Any], loc_id: str, references: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Describe a two-crosswalk route without asserting direct source overlap."""
    if resolved.get("match_type") != "crosswalk_overlap":
        return None
    if not any(ref.get("role") == "crosswalk_overlap" for ref in references):
        return None
    primary = resolved.get("primary_match") or {}
    source = primary.get("source") or {}
    intermediate = primary.get("target") or {}
    if not source.get("loc_id") or intermediate.get("loc_id") != loc_id:
        return None
    return {
        "kind": "via_intermediate_admin",
        "source_loc_id": source["loc_id"],
        "intermediate_loc_id": loc_id,
        "source_to_intermediate_share": primary.get("source_area_share"),
        "source_to_intermediate_denominator": "source_area",
        "intermediate_to_target_share_denominator": "intermediate_admin_area",
        "direct_source_target_overlap_evaluated": False,
    }


def _conversion_result_from_references(
    resolved: dict[str, Any], target: str, loc_id: str, references: list[dict[str, Any]],
) -> dict[str, Any]:
    if not references:
        return _clean_json({
            "ok": False,
            "from": resolved,
            "to_system": target,
            "results": [],
            "loc_id": loc_id,
            "error": {
                "code": "external_reference_not_found" if get_external_adapter(target) else "unsupported_target_system",
                "message": (f"no {target} reference is published for that loc_id"
                            if get_external_adapter(target) else f"no references found from loc_id to {target}"),
            },
        })
    payload = {
        "ok": True,
        "from": resolved,
        "to_system": target,
        "results": references,
        "loc_id": loc_id,
    }
    path = _intermediate_conversion_path(resolved, loc_id, references)
    if path:
        payload["conversion_path"] = path
    return _clean_json(payload)


def _geometry_lineage(record: dict[str, Any]) -> dict[str, Any]:
    """Return bounded source/material lineage without changing legacy fields."""
    explicit = record.get("lineage")
    if isinstance(explicit, dict) and explicit:
        return explicit
    lineage = {
        "material_id": record.get("material_id") or record.get("bank_id"),
        "bank_id": record.get("bank_id"),
        "release_id": record.get("release_id"),
        "source_id": record.get("source_id"),
        "source_ids": record.get("source_ids"),
        "source_system": record.get("source_system"),
        "source_vintage": record.get("source_vintage") or record.get("source_release"),
        "geometry_source": record.get("geometry_source"),
        "geometry_vintage": record.get("geometry_vintage"),
    }
    return {key: value for key, value in lineage.items() if value not in (None, "")}


def _shape_geometry_reference(
    loc_id: str,
    feature: dict[str, Any] | None,
    *,
    include_polygon: bool = False,
    include_info: bool = True,
) -> dict[str, Any]:
    canonical = canonicalize_loc_id(loc_id)
    if not feature:
        return {"ok": False, "loc_id": canonical, "has_shape": False, "error": "no geometry found"}
    props = feature.get("properties") or {}
    family = _reference_family(canonical, admin_level=props.get("admin_level"))
    payload = {
        "ok": True,
        "has_shape": True,
        "loc_id": props.get("local_loc_id") or canonical,
        "name": props.get("name"),
        "family": family,
        "admin_level": props.get("admin_level"),
        "centroid": {"lon": props.get("centroid_lon"), "lat": props.get("centroid_lat")},
        "bbox": [
            props.get("bbox_min_lon"),
            props.get("bbox_min_lat"),
            props.get("bbox_max_lon"),
            props.get("bbox_max_lat"),
        ],
        "valid_from": _first_populated(props, "valid_from", "valid_from_date"),
        "valid_to": _first_populated(props, "valid_to", "valid_to_date"),
        "geometry_vintage": props.get("geometry_vintage"),
        "bank_id": props.get("bank_id"),
        "lineage": _geometry_lineage(props),
    }
    if include_info:
        payload["info"] = get_location_info(canonical)
    if include_polygon:
        payload["geometry"] = feature.get("geometry")
    return _clean_json(payload)


def _metadata_geometry_reference(
    loc_id: str,
    row: dict[str, Any] | None,
    *,
    include_info: bool = True,
) -> dict[str, Any]:
    canonical = canonicalize_loc_id(loc_id)
    if not row:
        return {"ok": False, "loc_id": canonical, "has_shape": False, "error": "no geometry found"}
    family = _reference_family(canonical, admin_level=row.get("admin_level"))
    # MCP_UPGRADE_REMOVE: rely on the verified row-level availability field
    # once every selected geometry bank publishes one.
    has_shape = bool(row.get("has_polygon", True))
    payload = {
        "ok": has_shape,
        "has_shape": has_shape,
        "loc_id": row.get("loc_id") or row.get("source_loc_id") or canonical,
        "name": row.get("name"),
        "family": family,
        "admin_level": row.get("admin_level"),
        "centroid": {"lon": row.get("centroid_lon"), "lat": row.get("centroid_lat")},
        "bbox": [
            row.get("bbox_min_lon"),
            row.get("bbox_min_lat"),
            row.get("bbox_max_lon"),
            row.get("bbox_max_lat"),
        ],
        "valid_from": row.get("valid_from"),
        "valid_to": row.get("valid_to"),
        "geometry_vintage": row.get("geometry_vintage"),
        "bank_id": row.get("bank_id"),
        "lineage": _geometry_lineage(row),
    }
    if include_info:
        payload["info"] = get_location_info(canonical)
    return _clean_json(payload)


def get_geometry_references(
    loc_ids: list[str],
    *,
    include_polygon: bool = False,
    include_info: bool = True,
) -> dict[str, Any]:
    """Return geometry metadata for one or more loc_ids using one geometry fetch pipeline."""
    # Current administrative geometry is already keyed by the canonical loc_id
    # in the geometry bank.  Check that exact key first so a normal geometry
    # request does not open the reference graph merely to prove that its input
    # is unchanged.  Inputs that miss the exact bank still go through the graph
    # resolver, which preserves preferred-public-loc_id aliases.
    requested_ids = [canonicalize_loc_id(str(loc_id)) for loc_id in loc_ids if str(loc_id).strip()]
    retired_public_ids = {
        value for value in requested_ids
        if (
            value.startswith("USA-Z-") and len(value) == 11 and value[6:].isdigit()
        ) or (
            value.startswith("USA-TRIBAL-") and len(value) == 15 and value[11:].isdigit()
        )
    }
    direct_features: list[dict[str, Any]] = []
    if include_polygon:
        direct_features = (get_selection_geometries(requested_ids) or {}).get("features") or []
        direct_rows = []
    else:
        direct_rows = get_selection_geometry_metadata(requested_ids)
    direct_ids = {
        canonicalize_loc_id(str(row.get("loc_id") or row.get("source_loc_id") or ""))
        for row in direct_rows
        if (row.get("loc_id") or row.get("source_loc_id"))
        and row.get("admin_level") is not None
        and _reference_family(
            canonicalize_loc_id(str(row.get("loc_id") or row.get("source_loc_id") or "")),
            admin_level=row.get("admin_level"),
        ) in {"admin_0", "admin_local", "admin_geometry"}
    }
    if include_polygon:
        direct_ids = {
            canonicalize_loc_id(str((feature.get("properties") or {}).get("local_loc_id") or (feature.get("properties") or {}).get("loc_id") or ""))
            for feature in direct_features
            if (feature.get("properties") or {}).get("local_loc_id") or (feature.get("properties") or {}).get("loc_id")
        }
    else:
        # An explicit sidechain bank is just as authoritative for its own IDs
        # as an admin layout. Do not query the graph once per ZCTA/zone/etc.
        direct_ids.update({
            canonicalize_loc_id(str(row.get("loc_id") or row.get("source_loc_id") or ""))
            for row in direct_rows if row.get("loc_id") or row.get("source_loc_id")
        })
    pending_resolution_ids = [
        requested for requested in requested_ids
        if requested not in direct_ids or requested in retired_public_ids
    ]
    pending_resolutions = iter(resolve_loc_id_inputs(pending_resolution_ids))
    resolutions = [
        {
            "ok": True,
            "status": "unchanged",
            "requested_loc_id": requested,
            "loc_id": requested,
            "resolved_from_public_alias": False,
        }
        if requested in direct_ids and requested not in retired_public_ids else next(pending_resolutions)
        for requested in requested_ids
    ]
    canonical_ids = [str(item.get("loc_id")) for item in resolutions if item.get("ok") and item.get("loc_id")]
    if not include_polygon:
        fetched_ids = {
            canonicalize_loc_id(str(row.get("loc_id") or row.get("source_loc_id") or ""))
            for row in direct_rows
            if row.get("loc_id") or row.get("source_loc_id")
        }
        attempted_ids = set(requested_ids)
        missing_ids = [
            loc_id
            for loc_id in canonical_ids
            if canonicalize_loc_id(loc_id) not in fetched_ids
            and canonicalize_loc_id(loc_id) not in attempted_ids
        ]
        rows = [*direct_rows, *(get_selection_geometry_metadata(missing_ids) if missing_ids else [])]
        by_loc_id: dict[str, dict[str, Any]] = {}
        for row in rows:
            row_loc_id = row.get("loc_id") or row.get("source_loc_id")
            if row_loc_id:
                by_loc_id[canonicalize_loc_id(str(row_loc_id))] = row
        results = []
        for resolution in resolutions:
            if not resolution.get("ok"):
                results.append(_public_alias_error(resolution, shape=True))
                continue
            canonical = str(resolution.get("loc_id"))
            row = by_loc_id.get(canonical)
            result = _metadata_geometry_reference(canonical, row, include_info=include_info)
            result = _attach_geometry_supersession(result, canonical, row)
            results.append(_attach_public_alias_resolution(result, resolution))
        available = sum(1 for result in results if result.get("has_shape"))
        return _clean_json(
            {
                "ok": bool(results),
                "requested": len(resolutions),
                "available": available,
                "missing": len(resolutions) - available,
                "results": results,
            }
        )

    missing_canonical_ids = [loc_id for loc_id in canonical_ids if canonicalize_loc_id(loc_id) not in direct_ids]
    alias_features = (
        (get_selection_geometries(missing_canonical_ids) or {}).get("features") or []
        if missing_canonical_ids else []
    )
    features = [*direct_features, *alias_features]
    by_loc_id: dict[str, dict[str, Any]] = {}
    for feature in features:
        props = feature.get("properties") or {}
        feature_loc_id = props.get("local_loc_id") or props.get("loc_id")
        if feature_loc_id:
            by_loc_id[canonicalize_loc_id(str(feature_loc_id))] = feature
    results = []
    for resolution in resolutions:
        if not resolution.get("ok"):
            results.append(_public_alias_error(resolution, shape=True))
            continue
        canonical = str(resolution.get("loc_id"))
        feature = by_loc_id.get(canonical)
        result = _shape_geometry_reference(canonical, feature, include_polygon=include_polygon, include_info=include_info)
        props = (feature or {}).get("properties") if isinstance(feature, dict) else None
        result = _attach_geometry_supersession(result, canonical, props)
        results.append(_attach_public_alias_resolution(result, resolution))
    available = sum(1 for result in results if result.get("has_shape"))
    return _clean_json(
        {
            "ok": bool(results),
            "requested": len(resolutions),
            "available": available,
            "missing": len(resolutions) - available,
            "results": results,
        }
    )


def get_geometry_availability(loc_ids: list[str]) -> dict[str, Any]:
    """Return a lightweight shape-availability preflight for one or more loc_ids."""
    requested_ids = [canonicalize_loc_id(str(loc_id)) for loc_id in loc_ids if str(loc_id).strip()]
    retired_public_ids = {
        value for value in requested_ids
        if (
            value.startswith("USA-Z-") and len(value) == 11 and value[6:].isdigit()
        ) or (
            value.startswith("USA-TRIBAL-") and len(value) == 15 and value[11:].isdigit()
        )
    }
    rows = get_selection_geometry_metadata(requested_ids)
    direct_ids = {
        canonicalize_loc_id(str(row.get("loc_id") or row.get("source_loc_id") or ""))
        for row in rows if row.get("loc_id") or row.get("source_loc_id")
    }
    pending_resolution_ids = [
        requested for requested in requested_ids
        if requested not in direct_ids or requested in retired_public_ids
    ]
    pending_resolutions = iter(resolve_loc_id_inputs(pending_resolution_ids))
    resolutions = [
        {
            "ok": True,
            "status": "unchanged",
            "requested_loc_id": requested,
            "loc_id": requested,
            "resolved_from_public_alias": False,
        }
        if requested in direct_ids and requested not in retired_public_ids else next(pending_resolutions)
        for requested in requested_ids
    ]
    canonical_ids = [str(item.get("loc_id")) for item in resolutions if item.get("ok") and item.get("loc_id")]
    attempted_ids = set(requested_ids)
    alias_targets = [
        loc_id for loc_id in canonical_ids
        if canonicalize_loc_id(loc_id) not in direct_ids
        and canonicalize_loc_id(loc_id) not in attempted_ids
    ]
    if alias_targets:
        rows = [*rows, *get_selection_geometry_metadata(alias_targets)]
    by_loc_id: dict[str, dict[str, Any]] = {}
    for row in rows:
        row_loc_id = row.get("loc_id") or row.get("source_loc_id")
        if row_loc_id:
            by_loc_id[canonicalize_loc_id(str(row_loc_id))] = row
    items = []
    for resolution in resolutions:
        if not resolution.get("ok"):
            items.append(_public_alias_error(resolution, shape=True))
            continue
        loc_id = str(resolution.get("loc_id"))
        result = by_loc_id.get(loc_id)
        has_shape = bool(result and result.get("has_polygon", True))
        item = {
            "loc_id": loc_id,
            "has_shape": has_shape,
            "name": result.get("name") if result else None,
            "family": _reference_family(loc_id, admin_level=result.get("admin_level")) if has_shape else None,
            "admin_level": result.get("admin_level") if result else None,
            "centroid": {"lon": result.get("centroid_lon"), "lat": result.get("centroid_lat")} if has_shape else None,
            "bbox": [
                result.get("bbox_min_lon"),
                result.get("bbox_min_lat"),
                result.get("bbox_max_lon"),
                result.get("bbox_max_lat"),
            ] if has_shape else None,
        }
        if not item["has_shape"]:
            item["error"] = "no geometry found"
        item = _attach_geometry_supersession(item, loc_id, result)
        items.append(_attach_public_alias_resolution(item, resolution))
    available = sum(1 for item in items if item.get("has_shape"))
    return _clean_json(
        {
            "ok": bool(resolutions),
            "requested": len(resolutions),
            "available": available,
            "missing": len(resolutions) - available,
            "items": items,
            "results": items,
        }
    )


def get_geometry_reference(
    loc_id: str, *, include_polygon: bool = False, include_info: bool = False,
) -> dict[str, Any]:
    """Return geometry metadata, and optionally polygon, for an exchange loc_id."""
    payload = get_geometry_references(
        [loc_id], include_polygon=include_polygon, include_info=include_info,
    )
    results = payload.get("results") or []
    if not results:
        return {"ok": False, "loc_id": canonicalize_loc_id(loc_id), "has_shape": False, "error": "no geometry found"}
    return results[0]
