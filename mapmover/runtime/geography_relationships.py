"""Recorded and temporal relationships between canonical geographic identities.

The public ``compare_geographies`` tool is deliberately loc_id-keyed.  Name and
outside-code resolution remains the responsibility of ``resolve_reference``;
this module compares the resulting identities and their selected geometries.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import date
import math
import re
from functools import partial
from typing import Any, Callable

from contracts.mcp_surface import public_geometry_family_id

from .geography_reference import canonicalize_loc_id, classify_loc_id_family


UN_YUGOSLAVIA_SOURCE = "https://www.un.org/en/about-us/member-states/yugoslavia"
ISO_YUGOSLAVIA_SOURCE = "https://www.iso.org/files/live/sites/isoorg/files/archive/pdf/en/iso_3166-3_newsletter_i-3.pdf"
ISO_SERBIA_MONTENEGRO_SOURCE = "https://www.iso.org/files/live/sites/isoorg/files/archive/pdf/en/iso_3166-3_newsletter_i-4.pdf"


# These are referents, not merely strings.  The ISO YUG assertion spans more
# than one referent, so time-aware resolution selects SFRY before 1992 and FRY
# afterwards instead of pretending that the code denotes one immutable state.
HISTORICAL_ENTITIES: dict[str, dict[str, Any]] = {
    "HIST-YUG-SFRY": {
        "loc_id": "HIST-YUG-SFRY",
        "name": "Socialist Federal Republic of Yugoslavia",
        "short_name": "Yugoslavia",
        "family": "historical_admin_boundary",
        "valid_from": "1945-11-29",
        "valid_to": "1992-04-27",
        "authority": "United Nations",
        "source_url": UN_YUGOSLAVIA_SOURCE,
        "successors": [
            {"loc_id": "BIH", "name": "Bosnia and Herzegovina", "relationship_type": "equal_legal_successor", "effective_from": "1992-05-22"},
            {"loc_id": "HRV", "name": "Croatia", "relationship_type": "equal_legal_successor", "effective_from": "1992-05-22"},
            {"loc_id": "SVN", "name": "Slovenia", "relationship_type": "equal_legal_successor", "effective_from": "1992-05-22"},
            {"loc_id": "MKD", "name": "North Macedonia", "relationship_type": "equal_legal_successor", "effective_from": "1993-04-08", "name_at_transition": "The former Yugoslav Republic of Macedonia"},
            {"loc_id": "HIST-YUG-FRY", "name": "Federal Republic of Yugoslavia", "relationship_type": "equal_legal_successor", "effective_from": "1992-04-27"},
        ],
    },
    "HIST-YUG-FRY": {
        "loc_id": "HIST-YUG-FRY",
        "name": "Federal Republic of Yugoslavia",
        "short_name": "Yugoslavia",
        "family": "historical_admin_boundary",
        "valid_from": "1992-04-27",
        "valid_to": "2003-02-04",
        "authority": "ISO 3166 Maintenance Agency / United Nations",
        "source_url": ISO_YUGOSLAVIA_SOURCE,
        "successors": [
            {
                "loc_id": "HIST-SCG",
                "name": "Serbia and Montenegro",
                "relationship_type": "renamed_state",
                "effective_from": "2003-02-04",
                "source_url": ISO_YUGOSLAVIA_SOURCE,
            }
        ],
    },
    "HIST-SCG": {
        "loc_id": "HIST-SCG",
        "name": "Serbia and Montenegro",
        "family": "historical_admin_boundary",
        "valid_from": "2003-02-04",
        "valid_to": "2006-06-03",
        "authority": "ISO 3166 Maintenance Agency / United Nations",
        "source_url": ISO_SERBIA_MONTENEGRO_SOURCE,
        "successors": [
            {"loc_id": "SRB", "name": "Serbia", "relationship_type": "continuing_state", "effective_from": "2006-06-03"},
            {"loc_id": "MNE", "name": "Montenegro", "relationship_type": "separated_state", "effective_from": "2006-06-03"},
        ],
    },
}


def _parse_date(value: str | date | None, *, field: str) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, date):
        return value
    text = str(value).strip()
    try:
        if len(text) == 4:
            return date(int(text), 1, 1)
        if len(text) == 7:
            return date.fromisoformat(f"{text}-01")
        return date.fromisoformat(text[:10])
    except ValueError as exc:
        raise ValueError(f"{field} must be an ISO date or year") from exc


def _valid_on(entity: dict[str, Any], when: date | None) -> bool | None:
    if when is None:
        return None
    start = _parse_date(entity.get("valid_from"), field="valid_from")
    end = _parse_date(entity.get("valid_to"), field="valid_to")
    return (start is None or when >= start) and (end is None or when < end)


def _terminal_successors(
    loc_id: str,
    *,
    seen: set[str] | None = None,
    path: list[str] | None = None,
    relationship_chain: list[str] | None = None,
    terminal_hint: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    visited = set(seen or set())
    canonical = str(loc_id).strip().upper()
    if canonical in visited:
        return []
    visited.add(canonical)
    current_path = [*(path or []), canonical]
    entity = HISTORICAL_ENTITIES.get(canonical)
    if not entity:
        hint = terminal_hint or {}
        return [{
            "loc_id": canonical,
            "name": hint.get("name"),
            "relationship_type": "present_day_descendant",
            "path": current_path,
            "relationship_chain": list(relationship_chain or []),
            "geometry_request": {"tool": "get_geometry", "loc_id": canonical, "include_polygon": True},
        }]
    terminals: list[dict[str, Any]] = []
    for successor in entity.get("successors") or []:
        successor_id = str(successor.get("loc_id") or "").strip().upper()
        if not successor_id:
            continue
        nested = _terminal_successors(
            successor_id,
            seen=visited,
            path=current_path,
            relationship_chain=[*(relationship_chain or []), str(successor.get("relationship_type") or "successor")],
            terminal_hint=successor,
        )
        if nested:
            terminals.extend(nested)
        else:
            terminals.append(dict(successor))
    unique: dict[str, dict[str, Any]] = {}
    for item in terminals:
        item_id = str(item.get("loc_id") or "").strip().upper()
        if item_id:
            unique.setdefault(item_id, item)
    return list(unique.values())


def historical_entity_info(loc_id: str, *, as_of: str | date | None = None) -> dict[str, Any] | None:
    canonical = str(loc_id or "").strip().upper()
    entity = HISTORICAL_ENTITIES.get(canonical)
    if not entity:
        return None
    when = _parse_date(as_of, field="as_of")
    direct = []
    for item in entity.get("successors") or []:
        direct.append({
            **dict(item),
            "authority": item.get("authority") or entity.get("authority"),
            "source_url": item.get("source_url") or entity.get("source_url"),
        })
    return {
        **{key: value for key, value in entity.items() if key != "successors"},
        "as_of": when.isoformat() if when else None,
        "valid_at_requested_time": _valid_on(entity, when),
        "lifecycle_status": "historical",
        "direct_successors": direct,
        "present_day_descendants": _terminal_successors(canonical),
        "successor_cardinality": "many" if len(direct) > 1 else ("one" if direct else "none"),
        "successor_semantics": "Successor relationships are a graph; they do not assert identity equivalence or require one replacement.",
    }


def resolve_historical_country_reference(value: str, *, as_of: str | date | None = None) -> dict[str, Any] | None:
    """Resolve the maintained Yugoslavia/Serbia-Montenegro temporal assertions."""
    text = str(value or "").strip().upper().replace("_", "-")
    when = _parse_date(as_of, field="as_of")
    yugoslavia_aliases = {"YUG", "YU", "YUCS", "YUGOSLAVIA", "ISO3166-3-YUG", "HIST-YUG-SFRY", "HIST-YUG-FRY"}
    scg_aliases = {"SCG", "CS", "CSHH", "SERBIA AND MONTENEGRO", "HIST-SCG"}
    if text in yugoslavia_aliases:
        if text == "HIST-YUG-SFRY":
            selected = "HIST-YUG-SFRY"
        elif text == "HIST-YUG-FRY":
            selected = "HIST-YUG-FRY"
        elif when and when < date(1992, 4, 27):
            selected = "HIST-YUG-SFRY"
        else:
            selected = "HIST-YUG-FRY"
    elif text in scg_aliases:
        selected = "HIST-SCG"
    else:
        return None
    info = historical_entity_info(selected, as_of=when)
    result = {
        "ok": True,
        "from_system": "historical_country",
        "input": value,
        "as_of": when.isoformat() if when else None,
        "resolved_loc_id": selected,
        "resolved_family": "historical_admin_boundary",
        "match_type": "time_scoped_historical_identity",
        "valid_at_requested_time": info.get("valid_at_requested_time") if info else None,
        "lifecycle": info,
    }
    successor_ids = [
        str(item.get("loc_id") or "").strip().upper()
        for item in (info or {}).get("direct_successors") or []
        if str(item.get("loc_id") or "").strip()
    ]
    if successor_ids:
        successor_text = successor_ids[0] if len(successor_ids) == 1 else ", ".join(successor_ids)
        result["supersession"] = {
            "status": "superseded",
            "requested_loc_id": selected,
            "successor_loc_ids": successor_ids,
            "successor_included": False,
            "requires_explicit_selection": True,
            "prompt": f"This has been superseded by {successor_text}. Would you like that instead?",
        }
        if len(successor_ids) == 1:
            result["supersession"]["successor_loc_id"] = successor_ids[0]
    if text in yugoslavia_aliases and text not in {"HIST-YUG-SFRY", "HIST-YUG-FRY"}:
        assertions = []
        for referent_id in ("HIST-YUG-SFRY", "HIST-YUG-FRY"):
            referent = historical_entity_info(referent_id, as_of=when) or {}
            assertions.append({
                "loc_id": referent_id,
                "name": referent.get("name"),
                "valid_from": referent.get("valid_from"),
                "valid_to": referent.get("valid_to"),
                "valid_at_requested_time": referent.get("valid_at_requested_time"),
                "present_day_descendants": referent.get("present_day_descendants") or [],
            })
        result["name_history"] = assertions
        result["selection_note"] = (
            "Yugoslavia is a reused historical name/code assertion. The requested date selects a referent; "
            "when the date is later than every assertion, the latest expired referent is returned without creating a current country."
        )
    return result


def _identity_state(loc_id: str, when: date | None, *, include_successors: bool = True) -> dict[str, Any]:
    historical = historical_entity_info(loc_id, as_of=when)
    if historical:
        return historical
    canonical = canonicalize_loc_id(loc_id)
    from .reference_graph import identity_at, lifecycle_info

    graph_identity = identity_at(canonical, when, include_scope=True)
    lifecycle = (lifecycle_info(canonical, as_of=when, report_absence=True)
                 if when is not None or (include_successors and graph_identity) else {})
    if lifecycle.get("observed_period_absent"):
        return {"loc_id": canonical, "as_of": when.isoformat(), "valid_at_requested_time": False,
                "lifecycle_status": "absent_from_selected_source_edition", "direct_successors": [],
                "present_day_descendants": []}
    if graph_identity:
        valid_at = _valid_on(graph_identity, when)
        history = lifecycle.get("identity_history") or {}
        if when and valid_at is not False:
            first = history.get("first_observed_year")
            last = history.get("last_observed_year")
            active_from = _parse_date(history.get("code_active_from"), field="code_active_from")
            active_to = _parse_date(history.get("code_active_to_exclusive"), field="code_active_to_exclusive")
            if (active_from and when < active_from) or (active_to and when >= active_to):
                valid_at = False
            elif ((first and when.year < int(first)) or (last and when.year > int(last))
                  or when.year in (history.get("unobserved_years") or [])):
                valid_at = None
            elif not (graph_identity.get("valid_from") or active_from
                      or when.year in (history.get("observed_years") or [])):
                valid_at = None
        metadata = dict(graph_identity)
        if (metadata.get("geometry_status") == "historical_temporal_only"
                and re.fullmatch(r"USA-[A-Z]{2}-[0-9]{3}-[0-9]{6}", canonical)):
            from .detail_temporal_mcp import selected
            from .detail_temporal_release import read_shape_metadata
            detail = selected(canonical)
            vintage = str(metadata.get("source_vintage") or "")
            shape_date = when.isoformat() if when else (
                f"{vintage}-01-01" if re.fullmatch(r"[0-9]{4}", vintage) else None)
            if detail and shape_date:
                try:
                    shape = read_shape_metadata(detail[0], 3, canonical, as_of=shape_date)
                except KeyError:
                    pass
                else:
                    metadata.update(has_shape=shape["has_shape"], shape_source_year=shape["source_year"])
                    if not when and shape["has_shape"]:
                        metadata.update(shape_requires_as_of=True, suggested_shape_as_of=shape_date)
        if (lifecycle.get("identity_history") or {}).get("observed_name"):
            metadata["name"] = lifecycle["identity_history"]["observed_name"]
        family_level = re.fullmatch(r"admin_(\d+)", str(metadata.get("geography_family") or ""))
        if metadata.get("admin_level") is None and family_level:
            metadata["admin_level"] = int(family_level.group(1))
            metadata["admin_level_source"] = "geography_family"
        return {
            **metadata,
            "loc_id": canonical,
            "as_of": when.isoformat() if when else None,
            "valid_at_requested_time": valid_at,
            "lifecycle_status": "reference_graph_versioned",
            "temporal_confidence": ("insufficient_date_evidence" if when and valid_at is None
                                    else "authority_release_window"),
            "direct_successors": [],
            "present_day_descendants": [],
            **lifecycle,
        }
    if when is not None:
        from .reference_graph import identity

        known = identity(canonical)
        if known and str(known.get("geography_family") or "").startswith("admin_"):
            return {
                **known,
                "loc_id": canonical,
                "as_of": when.isoformat(),
                "valid_at_requested_time": False,
                "lifecycle_status": "absent_from_selected_source_edition",
                "temporal_confidence": "authority_release_window",
                "direct_successors": [],
                "present_day_descendants": [],
                **lifecycle,
            }
    return {
        "loc_id": canonical,
        "family": classify_loc_id_family(canonical),
        "as_of": when.isoformat() if when else None,
        "valid_at_requested_time": None,
        "lifecycle_status": "unversioned",
        "temporal_confidence": "unknown",
        "direct_successors": [],
        "present_day_descendants": [],
    }


def _admin_spine_relationship(left_loc_id: str, right_loc_id: str,
                              left_identity: dict[str, Any], right_identity: dict[str, Any]) -> dict[str, Any] | None:
    """Return relationship evidence encoded by canonical Admin Spine loc_ids.

    Administrative loc_ids are hierarchical paths.  Prefix containment is
    therefore authoritative and does not require loading either polygon.
    Sibling paths still expose their common ancestor, but are not treated as a
    complete spatial answer because adjacency and boundary contact need shapes.
    """
    left = canonicalize_loc_id(left_loc_id)
    right = canonicalize_loc_id(right_loc_id)
    # Source-specific bank families name a physical edition; the graph's
    # geography_family is the canonical Admin level for versioned rows.
    left_family = str(left_identity.get("geography_family") or left_identity.get("family") or "")
    right_family = str(right_identity.get("geography_family") or right_identity.get("family") or "")
    if not all(
        family.startswith("admin_")
        or (family == "administrative" and isinstance(identity.get("admin_level"), int))
        for family, identity in ((left_family, left_identity), (right_family, right_identity))
    ):
        return None

    left_parts = left.split("-")
    right_parts = right.split("-")
    common_parts: list[str] = []
    for left_part, right_part in zip(left_parts, right_parts):
        if left_part != right_part:
            break
        common_parts.append(left_part)
    common_ancestor = "-".join(common_parts) or None
    evidence = {
        "relationship_basis": "loc_id_admin_spine",
        "geometry_loaded": False,
        "common_ancestor_loc_id": common_ancestor,
        "left_admin_path": ["-".join(left_parts[:index]) for index in range(1, len(left_parts) + 1)],
        "right_admin_path": ["-".join(right_parts[:index]) for index in range(1, len(right_parts) + 1)],
    }
    if left == right:
        return {
            **evidence,
            "decisive": True,
            "hierarchy_relation": "same_identity",
            "spatial_relation": "equals",
            "intersects": True,
            "left_inside_right": True,
            "right_inside_left": True,
        }
    if len(left_parts) > len(right_parts) and left_parts[:len(right_parts)] == right_parts:
        return {
            **evidence,
            "decisive": True,
            "hierarchy_relation": "left_descends_from_right",
            "spatial_relation": "within",
            "intersects": True,
            "left_inside_right": True,
            "right_inside_left": False,
        }
    if len(right_parts) > len(left_parts) and right_parts[:len(left_parts)] == left_parts:
        return {
            **evidence,
            "decisive": True,
            "hierarchy_relation": "right_descends_from_left",
            "spatial_relation": "contains",
            "intersects": True,
            "left_inside_right": False,
            "right_inside_left": True,
        }
    # USA Admin 2 IDs are published Census county partition members.  The
    # selected source series and vintage identify one nationwide edition, so
    # distinct county members in that edition cannot have positive-area
    # overlap.  Do not extend this rule to separately selected country trees
    # or merely similar source labels.
    if (left_family == right_family == "admin_2"
            and all(re.fullmatch(r"USA-[A-Z]{2}-[0-9]{3}", value) for value in (left, right))
            and left_identity.get("source_system") == right_identity.get("source_system") == "source_series"
            and left_identity.get("source_vintage")
            and left_identity.get("source_vintage") == right_identity.get("source_vintage")):
        return {**evidence, "decisive": True, "relationship_basis": "same_edition_county_partition",
                "hierarchy_relation": "distinct_partition_members", "spatial_relation": "no_overlap",
                "intersects": False, "intersection_basis": "positive_area",
                "left_inside_right": False, "right_inside_left": False}
    return {
        **evidence,
        "decisive": False,
        "hierarchy_relation": "shared_ancestor" if common_ancestor else "separate_admin_trees",
    }


def _direct_graph_relationship(left_loc_id: str, right_loc_id: str,
                               edges: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Describe only the relation asserted by direct selected-graph edges."""
    if not edges:
        return None
    from .reference_graph import relationship_identifier
    from .relationship_selection import MINIMUM_CONTAINMENT_SHARE

    left = canonicalize_loc_id(left_loc_id)
    right = canonicalize_loc_id(right_loc_id)
    claims: set[str] = set()
    generic_overlap = False
    evidence = []
    for edge in edges:
        source = canonicalize_loc_id(str(edge.get("source_loc_id") or ""))
        target = canonicalize_loc_id(str(edge.get("target_loc_id") or ""))
        if {source, target} != {left, right}:
            continue
        identifier = relationship_identifier(edge)
        kind = str(edge.get("relationship_type") or edge.get("relationship") or "").strip().lower()
        if not kind and identifier.get("relationship_id_basis") == "selected_graph_measurement":
            kind = "spatial_overlap"
        direction = "left_to_right" if source == left else "right_to_left"
        if kind in {"strict_parent", "contained_by", "within"}:
            claims.add("within" if direction == "left_to_right" else "contains")
        elif kind in {"contains", "parent_of"}:
            claims.add("contains" if direction == "left_to_right" else "within")
        elif kind in {"equals", "equivalent_identity"}:
            claims.add("equals")
        # A negative result is permitted only from a direct, published
        # relationship row.  In particular, separate administrative trees
        # (or an absent edge) remain unknown.
        elif kind in {"disjoint", "no_overlap"}:
            claims.add("no_overlap")
        elif "overlap" in kind or kind == "intersects":
            left_share, right_share = (edge.get("source_area_share"), edge.get("target_area_share"))
            if source != left:
                left_share, right_share = right_share, left_share
            area = edge.get("intersection_area")
            full_left = isinstance(left_share, (int, float)) and MINIMUM_CONTAINMENT_SHARE <= left_share <= 1 + 1e-8
            full_right = isinstance(right_share, (int, float)) and MINIMUM_CONTAINMENT_SHARE <= right_share <= 1 + 1e-8
            equal = full_left and full_right and max(abs(1 - left_share), abs(1 - right_share)) <= 1e-8
            if isinstance(area, (int, float)) and area > 0:
                claims.add("equals" if equal else "within" if full_left and not full_right
                           else "contains" if full_right and not full_left else "overlaps")
            else:
                generic_overlap = True
        item = {
            "source_loc_id": source, "target_loc_id": target,
            **identifier,
            "relationship_type": kind or None,
            "relationship_subtype": edge.get("relationship_subtype"),
            "relationship_vintage": edge.get("relationship_vintage"),
            "valid_from": edge.get("valid_from"), "valid_to": edge.get("valid_to"),
            "source_area_share": edge.get("source_area_share"),
            "target_area_share": edge.get("target_area_share"),
            "intersection_area": edge.get("intersection_area"),
            "match_share": edge.get("match_share"), "method": edge.get("method"),
            "authority": edge.get("authority"), "direction": direction,
        }
        if edge.get("method") is not None:
            item["relationship_method"] = edge["method"]
        if edge.get("validity_basis"):
            item["validity_basis"] = edge["validity_basis"]
        share = edge.get("source_area_share" if source == left else "target_area_share")
        if share is not None:
            item["share_of_queried_place"] = share
        evidence.append(item)
    if not evidence:
        return None
    if generic_overlap and not claims:
        claims.add("overlaps")
    relation = next(iter(claims)) if len(claims) == 1 else "unknown"
    return {
        "relationship_basis": "selected_reference_graph",
        "geometry_loaded": False,
        "spatial_relation": relation,
        "intersects": (True if relation in {"equals", "within", "contains", "overlaps"}
                       else False if relation == "no_overlap" else None),
        "graph_evidence": evidence,
    }


def _comparison_country_alias(loc_id: str) -> str:
    """Resolve a unique published country ID before opening the graph."""
    canonical = canonicalize_loc_id(loc_id)
    country = canonical.split("-", 1)[0]
    if not canonical.startswith(country + "-G") or len(country) != 3:
        return canonical
    from .external_reference_adapters import country_loc_id_aliases

    return country_loc_id_aliases(country, [canonical]).get(canonical, canonical)


def _present_identity(identity: dict[str, Any], requested: str, alias: str) -> dict[str, Any]:
    """Expose a public family without replacing selected-graph provenance."""
    from .geometry_catalog import electoral_identity_metadata

    electoral_metadata = electoral_identity_metadata(identity)
    identity = dict(identity)
    identity.pop("geometry_bank", None)
    source_system = str(identity.get("source_system") or "")
    scope = str(identity.get("graph_scope") or "").lower()
    if source_system == "source_series" or source_system.startswith(("published_", "derived_from_")):
        identity.pop("source_system")
    if scope in {"global", "marine"}:
        from .geometry_catalog import load_geometry_catalog

        profile = next(
            (row for row in load_geometry_catalog().get("domain_profiles", [])
             if row.get("release_unit_id") == scope.upper()), {},
        )
        if profile.get("release_version"):
            identity["selected_geometry_release"] = profile["release_version"]
        if scope == "global" and identity.get("admin_level") == 0:
            from ..foundation_helpers import load_reference_json

            country_names = (load_reference_json("iso_codes.json") or {}).get("iso3_to_name") or {}
            display_name = country_names.get(identity.get("loc_id"))
            if display_name and identity.get("name") != display_name:
                identity["source_name"] = identity.get("name")
                identity["name"] = display_name
        vintage = identity.get("source_vintage")
        if isinstance(vintage, str) and re.fullmatch(r"\d+\.\d+\.\d+", vintage):
            identity["source_vintage_kind"] = "source_geometry_release"
        edition = next((part for family in profile.get("family_coverage") or []
                        for part in family.get("source_editions") or []
                        if part.get("source_system") == source_system and part.get("source_edition") == vintage), {})
        if edition.get("source_edition_label"):
            identity["source_edition_label"] = edition["source_edition_label"]
        if edition.get("source_edition_kind"):
            identity["source_vintage_kind"] = edition["source_edition_kind"]
        if identity.get("geometry_status") == "unpublished_candidate":
            identity.pop("geometry_status")
    if requested != alias:
        identity["requested_loc_id"] = requested
        identity["resolved_from_country_geometry_alias"] = True
        identity["country_geometry_alias_source"] = "global_to_preferred_lookup"
    source_family = identity.get("source_family") or identity.get("family")
    raw_family = identity.get("geography_family") or source_family
    raw_text = str(raw_family) if raw_family is not None else ""
    family = public_geometry_family_id(raw_text, identity.get("subtype"))
    # A source-specific administrative label (for example Canada's census
    # subdivision) is canonicalized only when the selected identity explicitly
    # declares its administrative level.  Do not guess from loc_id spelling.
    if family == raw_text and isinstance(identity.get("admin_level"), int):
        family = "administrative"
    if family is not None:
        identity["family"] = family
    if not identity.get("geography_family") and isinstance(identity.get("admin_level"), int) and family == "administrative":
        identity["geography_family"] = f"admin_{identity['admin_level']}"
    if not identity.get("native_id"):
        identity["native_id_status"] = "not_recorded"
    if source_family or raw_text:
        identity["source_family"] = source_family or raw_text
    identity.update(electoral_metadata)
    return identity


def _selected_admin_shape_relationship(left_id: str, right_id: str) -> dict[str, Any] | None:
    """Use selected current admin geometry when the graph has no pair evidence."""
    from duckdb import Error as DuckDBError
    from shapely import from_wkb
    from shapely.errors import GEOSException

    from .admin_spine_query import layout_available, load_rows_by_loc_ids
    from .global_admin0_query import load_global_admin0_bounds

    bounds_columns = ("bbox_min_lon", "bbox_min_lat", "bbox_max_lon", "bbox_max_lat")
    groups: dict[str, list[str]] = {}
    for loc_id in (left_id, right_id):
        groups.setdefault(loc_id.split("-", 1)[0], []).append(loc_id)
    rows = {}
    try:
        for country, ids in groups.items():
            if layout_available(country):
                metadata = load_rows_by_loc_ids(country, ids, columns=list(bounds_columns))
            elif ids == [country]:
                metadata = load_global_admin0_bounds(ids)
            else:
                return None
            if metadata is None or len(metadata) != len(ids):
                return None
            rows.update({row["loc_id"]: row for row in metadata.to_dict("records")})

        left_bounds, right_bounds = [
            tuple(float(rows[loc_id][column]) for column in bounds_columns)
            for loc_id in (left_id, right_id)
        ]
        if not all(
            all(math.isfinite(value) for value in bounds)
            and -180 <= bounds[0] < bounds[2] <= 180
            and -90 <= bounds[1] < bounds[3] <= 90
            for bounds in (left_bounds, right_bounds)
        ):
            return None
        if any(
            left_bounds[axis + 2] <= right_bounds[axis] or right_bounds[axis + 2] <= left_bounds[axis]
            for axis in (0, 1)
        ):
            basis = "selected_admin_bounds"
            loaded = False
        elif len(groups) == 1 and all(1 <= loc_id.count("-") <= 3 for loc_id in (left_id, right_id)):
            country, ids = next(iter(groups.items()))
            shape_rows = load_rows_by_loc_ids(country, ids, columns=["geometry"]).to_dict("records")
            shapes = {}
            for row in shape_rows:
                wkb = row.get("geometry")
                if not isinstance(wkb, (bytes, bytearray, memoryview)) or len(wkb) > 16 * 1024 * 1024:
                    return None
                shapes[row["loc_id"]] = from_wkb(bytes(wkb))
            left_shape, right_shape = shapes[left_id], shapes[right_id]
            if not all(geometry.is_valid and not geometry.is_empty
                       for geometry in (left_shape, right_shape)):
                return None
            if left_shape.relate_pattern(right_shape, "T********"):
                return None
            basis, loaded = "selected_admin_geometry", True
        else:
            return None
    except (KeyError, TypeError, ValueError, LookupError, OSError, DuckDBError, GEOSException):
        return None
    return {
        "relationship_basis": basis,
        "geometry_loaded": loaded,
        "spatial_relation": "no_overlap",
        "intersection_basis": "positive_area",
        "intersects": False,
        "left_inside_right": False,
        "right_inside_left": False,
    }


def _official_anchor_comparison(child, parent, reverse=False):
    """Confirm the selected official membership with the actual current shapes."""
    if (not child.get("geography_family") or child.get("admin_level") is not None
            or parent.get("admin_level") is None
            or child["loc_id"][:4] != parent["loc_id"][:4]):
        return None
    from .geometry_catalog import load_geometry_catalog
    from .loc_id_graph_info import _official_anchors
    from .selected_family_query import selected_family_point_route
    from .geometry_predicate_query import read_rows_by_ids
    from .admin_spine_query import load_rows_by_loc_ids
    from shapely import from_wkb
    from shapely.errors import GEOSException
    from duckdb import Error as DuckDBError

    key = child["loc_id"]
    try:
        anchor = _official_anchors(load_geometry_catalog(), [child]).get(key)
        if (not anchor or anchor[0] != parent["loc_id"]
                or anchor[1] != (parent.get("geography_family") or parent.get("family"))):
            return None
        route = selected_family_point_route(key[:3], child["geography_family"])
        if not route or route.embedded_current_source != anchor[2]:
            return None
        rows = read_rows_by_ids(route.index, [key], id_column="loc_id", raw_geoparquet=True,
                                columns=["geometry", "source_release", "anchor_loc_id"])
        child_row, = rows.to_dict("records")
        if child_row["anchor_loc_id"] != anchor[0] or child_row["source_release"] != anchor[2]:
            return None
        # The admitted Arrow reader preserves GeoParquet WKB. DuckDB's
        # projected dataframe conversion cannot represent a native GEOMETRY.
        parent_row, = load_rows_by_loc_ids(key[:3], [anchor[0]], columns=None).to_dict("records")
        if child_row["loc_id"] != key or parent_row["loc_id"] != anchor[0]:
            return None
        a, b = [from_wkb(bytes(row["geometry"])) for row in (child_row, parent_row)]
        if a.is_empty or b.is_empty or not a.is_valid or not b.is_valid or not b.covers(a):
            return None
    except (ValueError, LookupError, TypeError, OSError, GEOSException, DuckDBError):
        return None
    return dict(spatial_relation="contains" if reverse else "within",
                relationship_basis="official_membership_and_selected_geometry",
                geometry_loaded=True, intersects=True, authority=anchor[2])


def compare_geographies(
    left_loc_id: str,
    right_loc_id: str,
    *,
    as_of: str | date | None = None,
    left_as_of: str | date | None = None,
    right_as_of: str | date | None = None,
    include_successors: bool = True,
    resolution_fetcher: Callable[[str], dict[str, Any]] | None = None,
    identity_fetcher: Callable[[str, date | None], dict[str, Any]] | None = None,
    graph_fetcher: Callable[[str, str], list[dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    """Compare two identities using hierarchy and direct graph evidence only."""
    from .reference_exchange import resolve_loc_id_input

    resolution_fetcher = resolution_fetcher or resolve_loc_id_input
    identity_fetcher = identity_fetcher or partial(_identity_state, include_successors=include_successors)
    left_requested = canonicalize_loc_id(left_loc_id)
    right_requested = canonicalize_loc_id(right_loc_id)
    left_alias = _comparison_country_alias(left_requested)
    right_alias = _comparison_country_alias(right_requested)
    left_resolution = resolution_fetcher(left_alias)
    right_resolution = resolution_fetcher(right_alias)
    failed = [(side, loc_id, item) for side, loc_id, item in (
        ("left", left_requested, left_resolution), ("right", right_requested, right_resolution),
    ) if not item.get("ok")]
    if failed:
        error = failed[0][2].get("error") or {}
        labels = ", ".join(f"{side} ({loc_id})" for side, loc_id, _ in failed)
        return {
            "ok": False,
            "error": {
                **error,
                "code": error.get("code") or "public_loc_id_resolution_failed",
                "message": f"{labels}: {error.get('message') or 'preferred public loc_id could not be resolved safely'}",
            },
            "left_resolution": left_resolution,
            "right_resolution": right_resolution,
        }
    left_id = str(left_resolution.get("loc_id") or "").strip().upper()
    right_id = str(right_resolution.get("loc_id") or "").strip().upper()
    if not left_id or not right_id:
        return {"ok": False, "error": {"code": "invalid_comparison", "message": "left_loc_id and right_loc_id are required"}}
    common_when = _parse_date(as_of, field="as_of")
    left_when = _parse_date(left_as_of, field="left_as_of") or common_when
    right_when = _parse_date(right_as_of, field="right_as_of") or common_when
    # A current identity and its public aliases were already checked. Keep
    # dated and historical routes eligible even when current identities miss.
    for side, key, resolution, when in (
        ("left", left_id, left_resolution, left_when), ("right", right_id, right_resolution, right_when),
    ):
        if when is None and resolution.get("indexed_identity_miss") and key not in HISTORICAL_ENTITIES:
            return {"ok": False, "error": {"code": "loc_id_not_found",
                    "message": f"No selected graph or admitted historical identity for {side} ({key})."}}
    left_identity = dict(identity_fetcher(left_id, left_when))
    right_identity = dict(identity_fetcher(right_id, right_when))
    admin_relationship = _admin_spine_relationship(left_id, right_id, left_identity, right_identity)
    missing = [f"{side} ({loc_id})" for side, loc_id, item in (
        ("left", left_requested, left_identity), ("right", right_requested, right_identity),
    ) if item.get("lifecycle_status") == "unversioned"]
    if missing:
        return {
            "ok": False,
            "error": {"code": "loc_id_not_found",
                      "message": f"No selected graph or admitted historical identity for {', '.join(missing)}."},
            "left": _present_identity(left_identity, left_requested, left_alias),
            "right": _present_identity(right_identity, right_requested, right_alias),
        }
    if left_resolution.get("resolved_from_public_alias"):
        left_identity["requested_loc_id"] = left_resolution.get("requested_loc_id")
        left_identity["resolved_from_public_alias"] = True
    if right_resolution.get("resolved_from_public_alias"):
        right_identity["requested_loc_id"] = right_resolution.get("requested_loc_id")
        right_identity["resolved_from_public_alias"] = True
    if not include_successors:
        for identity in (left_identity, right_identity):
            identity.pop("direct_successors", None)
            identity.pop("present_day_descendants", None)
    left_response = _present_identity(left_identity, left_requested, left_alias)
    right_response = _present_identity(right_identity, right_requested, right_alias)

    left_valid = left_identity.get("valid_at_requested_time")
    right_valid = right_identity.get("valid_at_requested_time")
    if left_valid is False or right_valid is False:
        temporal_relation = "one_or_more_not_valid"
    elif left_when != right_when:
        temporal_relation = "different_reference_dates"
    elif left_valid is True and right_valid is True:
        temporal_relation = "coexistent"
    else:
        temporal_relation = "coexistence_unknown"

    if (left_id != right_id and (left_when != right_when or left_when is None)) or (
            left_when and right_when and left_when != right_when):
        from .tract_comparisons import pair_evidence
        evidence = pair_evidence(left_response, right_response, left_when, right_when)
        if evidence and left_valid is not False and right_valid is not False:
            return {"ok": True, "left": left_response, "right": right_response,
                    "temporal_relation": temporal_relation, "geometry_loaded": False,
                    "spatial_relation": "not_evaluated", "relationship_basis": "tract_edition_link",
                    "tract_relationship": evidence,
                    "reason": "This link compares source editions. It does not establish same-date containment."}
    if include_successors and left_id != right_id:
        for earlier, later, side in ((left_identity, right_id, "left"), (right_identity, left_id, "right")):
            for edge in earlier.get("direct_successors") or []:
                if edge.get("loc_id") == later and edge.get("relationship_type") == "superseded_by":
                    return dict(ok=True, left=left_response, right=right_response,
                                temporal_relation="superseded_by" if side == "left" else "succeeds",
                                relationship_basis="administrative_lifecycle", lifecycle_event=edge,
                                geometry_loaded=False, spatial_relation="not_evaluated",
                                reason="A documented successor link does not establish identical boundaries.")
    if left_valid is False or right_valid is False:
        return {
            "ok": True, "left": left_response, "right": right_response,
            "temporal_relation": temporal_relation,
            "relationship_basis": "selected_reference_graph",
            "geometry_loaded": False,
            "spatial_relation": "not_evaluated",
            "reason": "one or more identities are not valid at the requested time",
        }
    if temporal_relation == "coexistence_unknown" and left_when is not None:
        return {
            "ok": True, "left": left_response, "right": right_response,
            "temporal_relation": temporal_relation,
            "relationship_basis": "selected_reference_graph",
            "geometry_loaded": False, "spatial_relation": "unknown",
            "reason": "The selected sources do not establish both identities on this date. "
                      "First observation is not proof of a creation date.",
        }
    if left_when != right_when and (left_when is not None or right_when is not None):
        return {
            "ok": True, "left": left_response, "right": right_response,
            "temporal_relation": temporal_relation,
            "relationship_basis": "selected_reference_graph",
            "geometry_loaded": False, "spatial_relation": "not_evaluated",
            "reason": "pairwise spatial relation requires one shared comparison date",
        }
    if left_id == right_id:
        return {
            "ok": True, "left": left_response, "right": right_response,
            "temporal_relation": temporal_relation,
            "relationship_basis": "same_graph_identity",
            "geometry_loaded": False, "spatial_relation": "equals",
            "intersects": True,
        }

    if admin_relationship and admin_relationship.get("decisive"):
        return {
            "ok": True,
            "left": left_response,
            "right": right_response,
            "temporal_relation": temporal_relation,
            **{key: value for key, value in admin_relationship.items() if key != "decisive"},
        }

    if graph_fetcher is None:
        from .reference_graph import relationships_between_loc_ids

        graph_fetcher = relationships_between_loc_ids
    from .relationship_selection import bind_electoral_window, edge_in_window, select_measured_edges

    identities_by_id = {left_id: left_identity, right_id: right_identity}
    graph_edges = [bind_electoral_window(edge, identities_by_id) for edge in graph_fetcher(left_id, right_id)]
    if left_when is not None:
        graph_edges = [edge for edge in graph_edges
                       if (edge.get("valid_from") or edge.get("valid_to")) and edge_in_window(edge, left_when)]
    graph_edges = select_measured_edges(graph_edges, as_of=left_when or right_when)
    graph_relationship = _direct_graph_relationship(left_id, right_id, graph_edges)
    if graph_relationship:
        return {
            "ok": True,
            "left": left_response,
            "right": right_response,
            "temporal_relation": temporal_relation,
            **graph_relationship,
            **({
                "hierarchy_relation": admin_relationship.get("hierarchy_relation"),
                "common_ancestor_loc_id": admin_relationship.get("common_ancestor_loc_id"),
            } if admin_relationship else {}),
        }
    if left_when is None and right_when is None:
        membership = (_official_anchor_comparison(left_identity, right_identity)
                      or _official_anchor_comparison(right_identity, left_identity, reverse=True))
        if membership:
            return dict(ok=True, left=left_response, right=right_response,
                        temporal_relation=temporal_relation, **membership)
    if admin_relationship and left_when is None:
        spatial_evidence = _selected_admin_shape_relationship(left_id, right_id)
        if spatial_evidence:
            return {
                "ok": True, "left": left_response, "right": right_response,
                "temporal_relation": temporal_relation,
                "hierarchy_relation": admin_relationship["hierarchy_relation"],
                "common_ancestor_loc_id": admin_relationship["common_ancestor_loc_id"],
                **spatial_evidence,
            }
    return {
        "ok": True,
        "left": left_response,
        "right": right_response,
        "temporal_relation": temporal_relation,
        "relationship_basis": "selected_reference_graph",
        "geometry_loaded": False,
        **({
            "hierarchy_relation": admin_relationship.get("hierarchy_relation"),
            "common_ancestor_loc_id": admin_relationship.get("common_ancestor_loc_id"),
        } if admin_relationship else {}),
        "spatial_relation": "unknown",
        "reason": "no direct pair relationship is published for the selected time in the selected graph; absence does not prove no overlap",
    }


def compare_geographies_batch(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Compare many pairs with cached identity and exact-pair graph reads."""
    from .reference_exchange import resolve_loc_id_input
    from .reference_graph import ReferenceRouteUnavailable, relationships_between_loc_ids

    requested_ids: list[str] = []
    seen_requested: set[str] = set()
    for item in items:
        for field in ("left_loc_id", "right_loc_id"):
            requested = _comparison_country_alias(str(item.get(field) or ""))
            if requested and requested not in seen_requested:
                seen_requested.add(requested)
                requested_ids.append(requested)

    resolutions = {requested: resolve_loc_id_input(requested) for requested in requested_ids}
    identity_cache: dict[tuple[str, date | None, bool], dict[str, Any]] = {}
    graph_cache: dict[tuple[str, str], list[dict[str, Any]]] = {}

    def cached_resolution(loc_id: str) -> dict[str, Any]:
        canonical = canonicalize_loc_id(loc_id)
        return resolutions.get(canonical) or resolve_loc_id_input(canonical)

    def cached_graph(left_loc_id: str, right_loc_id: str) -> list[dict[str, Any]]:
        left = canonicalize_loc_id(left_loc_id)
        right = canonicalize_loc_id(right_loc_id)
        key = tuple(sorted((left, right)))
        if key not in graph_cache:
            graph_cache[key] = relationships_between_loc_ids(left, right)
        return graph_cache[key]

    def cached_identity(loc_id: str, when: date | None, *, include_successors: bool) -> dict[str, Any]:
        key = (canonicalize_loc_id(loc_id), when, include_successors)
        if key not in identity_cache:
            identity_cache[key] = _identity_state(key[0], when, include_successors=include_successors)
        return deepcopy(identity_cache[key])

    results: list[dict[str, Any]] = []
    for item in items:
        left_loc_id = str(item.get("left_loc_id") or "").strip()
        right_loc_id = str(item.get("right_loc_id") or "").strip()
        if not left_loc_id or not right_loc_id:
            results.append({
                "ok": False,
                "error": {
                    "code": "invalid_comparison",
                    "message": "left_loc_id and right_loc_id are required",
                },
            })
            continue
        try:
            include_successors = bool(item.get("include_successors", True))
            results.append(compare_geographies(
                left_loc_id,
                right_loc_id,
                as_of=item.get("as_of"),
                left_as_of=item.get("left_as_of"),
                right_as_of=item.get("right_as_of"),
                include_successors=include_successors,
                resolution_fetcher=cached_resolution,
                identity_fetcher=partial(cached_identity, include_successors=include_successors),
                graph_fetcher=cached_graph,
            ))
        except ReferenceRouteUnavailable as exc:
            results.append({"ok": False, "error": {"code": "reference_route_unavailable", "message": str(exc)}})
        except ValueError as exc:
            results.append({
                "ok": False,
                "error": {"code": "invalid_temporal_selector", "message": str(exc)},
            })
        except Exception as exc:
            results.append({
                "ok": False,
                "error": {"code": "compare_geographies_failed", "message": str(exc)},
            })
    return results
