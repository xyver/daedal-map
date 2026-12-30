from __future__ import annotations

import re
import unicodedata
from functools import lru_cache
from typing import Any

import pandas as pd

from ..foundation_helpers import load_reference_json
from ..geometry_handlers import (
    get_selection_geometries,
    load_subcounty_geometry,
    resolve_point_to_location as legacy_resolve_point_to_location,
)
from ..name_standardizer import NameStandardizer
from ..reference.usa.location_lookup import by_zip as usa_zip_lookup
from .admin_hierarchy import get_parent_loc_id, infer_admin_level_from_loc_id
from .geography_reference import (
    canonicalize_loc_id,
    classify_loc_id_family,
    translate_geometry_id_to_local_id,
)
from .marine_point_resolution import resolve_point_to_marine_stack
from .graph_name_lookup import coextensive_admin_name_pair, name_keys, place_candidates, polygon_candidates, spine_candidates

_LOC_ID_RE = re.compile(r"^[A-Z]{3}(?:-[A-Z0-9]+)+$|^[A-Z]{3}$")
_USA_ZIP_RE = re.compile(r"^\d{5}$")
_NAME_STANDARDIZER: NameStandardizer | None = None
_TEXT_COLLAPSE_RE = re.compile(r"[^a-z0-9]+")
_ADMIN_TEXT_SUFFIX_RE = re.compile(
    r"\b(county|parish|borough|municipality|municipio|district|region|province|state|prefecture|department|departement|oblast|county of)\b",
    re.IGNORECASE,
)


def _explicit_admin_level_from_text(value: str) -> int | None:
    """Return a conservative level hint only for unambiguous grain words."""
    text = str(value or "").strip().lower()
    if re.search(r"\b(state|province)\b", text):
        return 1
    if re.search(r"\b(county|parish|municipio|county of)\b", text):
        return 2
    return None


def normalize_geometry_longitude(value: float) -> float:
    """Normalize a wrapped map longitude to the GeoJSON/geometry convention.

    MapLibre may report an equivalent wrapped longitude such as ``200.8`` for
    a Pacific click. Geometry banks use the conventional ``[-180, 180)``
    domain, so containment must use the normalized coordinate. The caller may
    still retain the original requested longitude for display/audit.
    """
    longitude = float(value)
    return ((longitude + 180.0) % 360.0) - 180.0


def _attach_requested_point(payload: dict[str, Any], *, lon: float, lat: float, normalized_lon: float) -> dict[str, Any]:
    if normalized_lon != lon:
        payload["requested_point"] = {"lon": lon, "lat": lat}
        payload["point"] = {"lon": normalized_lon, "lat": lat}
    return payload


def _get_name_standardizer() -> NameStandardizer:
    global _NAME_STANDARDIZER
    if _NAME_STANDARDIZER is None:
        _NAME_STANDARDIZER = NameStandardizer()
    return _NAME_STANDARDIZER


def _normalize_admin_text(value: Any) -> str:
    try:
        if value is None or pd.isna(value):
            return ""
    except Exception:
        if value is None:
            return ""
    text = str(value).strip().lower()
    if not text:
        return ""
    text = text.replace("&", " and ")
    text = _ADMIN_TEXT_SUFFIX_RE.sub(" ", text)
    text = text.replace("ü", "u").replace("ö", "o").replace("ä", "a").replace("ß", "ss")
    text = "".join(char for char in unicodedata.normalize("NFKD", text) if not unicodedata.combining(char))
    text = _TEXT_COLLAPSE_RE.sub(" ", text)
    text = " ".join(text.split())
    return text


# Preserve words such as "State" in formal country names. Administrative suffix
# removal belongs to local place lookup. Cache only the normalization of a string.
@lru_cache(maxsize=2048)
def _country_key(value: str | None) -> str:
    return NameStandardizer._normalize_lookup_text(value)


def _country_forms(query: str):
    """Try only reviewed names. Keep internal articles and expand whole tokens."""
    key = _country_key(query)
    yield key
    if key.endswith(" special administrative region"):
        yield key.removesuffix(" special administrative region") + " sar"
        yield key.removesuffix(" special administrative region")
    bare = re.sub(r"^the | the$", "", key)
    if bare != key:
        yield bare
    expanded = re.sub(r"\brep\b", "republic", bare)
    if expanded != bare:
        yield expanded


def country_scope_guidance(query: str) -> str | None:
    rules = load_reference_json("country_aliases.json") or {}
    guidance = rules.get("scope_guidance") or {}
    return next((guidance[k] for k in _country_forms(query) if k in guidance), None)


def resolve_country_name(query: str, *, allow_iso2: bool = False) -> dict[str, Any] | None:
    from .geometry_catalog import load_geometry_catalog

    normalized_query = _country_key(query)
    if not normalized_query or country_scope_guidance(query):
        return None

    iso = load_reference_json("iso_codes.json") or {}
    iso_names = iso.get("iso3_to_name") or {}
    known_loc_ids: dict[str, Any] = {}
    known_names: dict[str, str] = {}
    for row in load_geometry_catalog().get("global_admin_baseline") or []:
        loc_id = str(row.get("country_code") or "").strip()
        if not loc_id or row.get("geometry_status") != "available":
            continue
        name = row.get("label")
        if _country_key(name) == normalized_query:
            return _build_match_entry(
                loc_id,
                admin_level=0,
                name=iso_names.get(loc_id.upper()) or name,
                method="geometry_name_lookup",
                source_loc_id=loc_id,
            )
        known_loc_ids.setdefault(loc_id.upper(), name)
        known_names.setdefault(_country_key(name), loc_id.upper())

    # Fall back to the shared synonym crosswalk only after every formal
    # geometry name has failed, so an exact geometry match always wins. The
    # standardizer already indexes common names, abbreviations, and codes, so
    # country synonyms stay in one place instead of being duplicated here.
    aliases = load_reference_json("country_aliases.json") or {}
    for code, label in iso_names.items():
        if code in known_loc_ids:
            known_names.setdefault(_country_key(label), code)
    # The baseline is a data asset, not a second resolver implementation.
    # `aliases` retains geometry-catalog spellings, while `name_aliases`
    # carries user-facing names whose canonical spelling is the ISO reference.
    # A selected country's own graph aliases are considered earlier in the
    # resolver; this is only the Admin-0 fallback.
    baseline_names = {
        _country_key(alias): target
        for alias, target in (aliases.get("name_aliases") or {}).items()
        if isinstance(alias, str) and isinstance(target, str)
    }
    target = baseline_names.get(
        normalized_query,
        (aliases.get("aliases") or {}).get(normalized_query, normalized_query),
    )
    code = query.strip().upper()
    alias_iso3 = (aliases.get("code_aliases") or {}).get(code, code)
    # A two-letter code is only interpreted in an explicit GLOBAL lookup.
    if allow_iso2 and re.fullmatch("[A-Z]{2}", query.strip()):
        alias_iso3 = (iso.get("iso2_to_iso3") or {}).get(code, alias_iso3)
    if alias_iso3 not in known_loc_ids:
        alias_iso3 = known_names.get(_country_key(target)) or known_names.get(normalized_query)
    if not alias_iso3:
        for lookup in _country_forms(query):
            alias_iso3 = known_names.get(_country_key(baseline_names.get(lookup, lookup)))
            if alias_iso3:
                normalized_query = lookup
                break
    if alias_iso3 and alias_iso3 in known_loc_ids:
        entry = _build_match_entry(
            alias_iso3,
            admin_level=0,
            name=iso_names.get(alias_iso3) or known_loc_ids[alias_iso3],
            method="country_synonym_lookup",
            source_loc_id=alias_iso3,
        )
        if normalized_query in aliases.get("historical_names", ()):
            entry["scope_note"] = (f"Historical name. {alias_iso3} identifies the modern reporting area. "
                                   "Verify the year and source boundaries before using historical data.")
        return entry
    return None


def _level_key(admin_level: int | None) -> str | None:
    if admin_level is None or admin_level < 0:
        return None
    return f"admin_{int(admin_level)}"


def _build_match_entry(
    loc_id: str,
    *,
    admin_level: int | None,
    name: str | None = None,
    method: str,
    confidence: float = 1.0,
    canonical_match: bool = True,
    source_loc_id: str | None = None,
) -> dict[str, Any]:
    canonical_loc_id = canonicalize_loc_id(loc_id)
    inferred_level = infer_admin_level_from_loc_id(canonical_loc_id)
    return {
        "loc_id": canonical_loc_id,
        "admin_level": int(admin_level if admin_level is not None else inferred_level or 0),
        "name": str(name).strip() if isinstance(name, str) and str(name).strip() else None,
        "method": method,
        "confidence": float(confidence),
        "canonical_match": bool(canonical_match),
        "source_loc_id": source_loc_id or canonical_loc_id,
    }


def _resolve_local_deep_geometry_name(loc_id: str, admin_level: int) -> str | None:
    """Read one canonical Admin 3+ row to label a derived point-result parent.

    Deep point resolution deliberately derives its parent chain from the
    canonical loc_id rather than loading whole state files.  That made the
    parent IDs correct but left their display names blank in the point popup.
    This is a projected, exact-ID read of a single partition row.
    """
    if admin_level < 3:
        return None
    parts = canonicalize_loc_id(loc_id).split("-")
    if len(parts) < 2:
        return None
    iso3 = parts[0]
    state_abbrev = parts[1] if iso3 == "USA" else None
    try:
        frame = load_subcounty_geometry(
            iso3,
            admin_level=admin_level,
            state_abbrev=state_abbrev,
            loc_ids=[loc_id],
            columns=["loc_id", "name"],
        )
    except Exception:
        return None
    if frame is None or frame.empty:
        return None
    value = frame.iloc[0].get("name")
    return str(value).strip() if isinstance(value, str) and value.strip() else None


def _coerce_float(value: Any) -> float | None:
    try:
        if value is None or value == "":
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _looks_like_us_zip(query: str, country_hint: str | None = None) -> bool:
    value = str(query or "").strip()
    if not _USA_ZIP_RE.fullmatch(value):
        return False
    if not country_hint:
        return True
    hint = str(country_hint).strip().upper()
    return hint in {"USA", "US", "UNITED STATES", "UNITED STATES OF AMERICA"}


def _resolve_us_zip_to_stack(query: str) -> dict[str, Any]:
    value = str(query or "").strip()
    if not _looks_like_us_zip(value):
        return {}

    row = usa_zip_lookup(value)
    if not isinstance(row, dict):
        return {
            "query": value,
            "match_type": "postal_code",
            "matches": {},
            "deepest_resolved_loc_id": None,
            "deepest_resolved_admin_level": None,
            "should_persist_deepest_loc_id": False,
            "error": "no ZIP crosswalk match found",
        }

    matches: dict[str, dict[str, Any]] = {
        "admin_0": _build_match_entry(
            row.get("country_loc_id") or "USA",
            admin_level=0,
            method="postal_crosswalk",
        )
    }
    state_loc_id = str(row.get("state_loc_id") or "").strip()
    county_loc_id = str(row.get("county_loc_id") or "").strip()
    if state_loc_id:
        matches["admin_1"] = _build_match_entry(
            state_loc_id,
            admin_level=1,
            name=row.get("state_abbrev"),
            method="postal_crosswalk",
        )
    if county_loc_id:
        matches["admin_2"] = _build_match_entry(
            county_loc_id,
            admin_level=2,
            name=row.get("county_name"),
            method="postal_crosswalk",
        )

    deepest_loc_id = county_loc_id or state_loc_id or "USA"
    deepest_level = _level_key(infer_admin_level_from_loc_id(deepest_loc_id))
    return {
        "query": value,
        "match_type": "postal_code",
        "postal_code": value,
        "postal_system": "usa_zip_crosswalk",
        "postal_metadata": {
            "county_count": row.get("county_count"),
            "all_counties": row.get("all_counties") or [],
        },
        "matches": matches,
        "deepest_resolved_loc_id": deepest_loc_id,
        "deepest_resolved_admin_level": deepest_level,
        "should_persist_deepest_loc_id": bool(deepest_loc_id),
    }


def _iter_parent_chain(loc_id: str, stop_level_inclusive: int) -> list[tuple[int, str]]:
    current = canonicalize_loc_id(loc_id)
    current_level = infer_admin_level_from_loc_id(current)
    if current_level is None:
        return []

    out: list[tuple[int, str]] = []
    while current_level is not None and current_level > stop_level_inclusive:
        out.append((current_level, current))
        parent = get_parent_loc_id(current)
        if not parent:
            break
        current = parent
        current_level = infer_admin_level_from_loc_id(current)
    if current_level is not None and current_level >= stop_level_inclusive:
        out.append((current_level, current))
    return out


def _related_place(county: dict[str, Any], candidate: dict[str, Any]) -> dict[str, Any] | None:
    """Offer a named place only when the selected graph confirms containment."""
    from .reference_graph import relationships_for_loc_id

    area_id, place_id = str(county["loc_id"]), str(candidate["loc_id"])
    try:
        edges = relationships_for_loc_id(
            place_id, counterpart_families={f"admin_{county['admin_level']}"},
            counterpart_prefixes=(area_id,), limit=16,
        )
    except Exception:
        # Supporting evidence must not block the independently matched administrative name.
        return None
    for edge in edges:
        if edge.get("source_loc_id") == place_id and edge.get("target_loc_id") == area_id:
            share = edge.get("source_area_share")
            if edge.get("relationship_type") == "strict_parent" or (
                edge.get("relationship_type") in {"overlap", "spatial_overlap"}
                and isinstance(share, (int, float)) and share >= 0.999
            ):
                return {"loc_id": place_id, "name": candidate["name"], "family": candidate["family"],
                        "basis": "selected_graph_containment"}
    return None


def reviewed_admin_alias(value, country, admin_level_hint=None, parent_scope=None):
    """Apply the shared name, level and owner rules without selecting an edition."""
    rules = (load_reference_json("admin_levels.json") or {}).get("_geography_name_aliases") or {}
    aliases = rules.get(country, {})
    normalized = _normalize_admin_text(value)
    literal_name = " ".join(value.casefold().split())
    explicit_text_level = _explicit_admin_level_from_text(value)
    matched_alias = None
    for alias, target in aliases.items():
        if isinstance(target, dict) and target.get("require_period"):
            # Keep Penn. (state abbreviation) distinct from Penn (place).
            if literal_name.replace(" ", "") != alias.casefold() or parent_scope:
                continue
            if admin_level_hint in (None, 1):
                matched_alias = target
                break
            continue
        if isinstance(target, dict) and target.get("literal_only"):
            # A bare alias must never capture a different qualified area
            # (e.g. Osaka Prefecture, Guangzhou Province or Hawaii County).
            if NameStandardizer._normalize_lookup_text(value) != NameStandardizer._normalize_lookup_text(alias):
                continue
        if isinstance(target, dict) and target.get("include_literal") and literal_name != alias.casefold():
            continue
        if _explicit_admin_level_from_text(alias) is not None and literal_name != alias.casefold():
            continue
        alias_parent = target.get("parent_loc_id") if isinstance(target, dict) else None
        if alias_parent:
            # Scoped place nicknames are literal. Keep punctuation (L.A. vs LA)
            # and never reinterpret an explicit administrative level or other state.
            if admin_level_hint is not None or literal_name != alias.casefold():
                continue
            if parent_scope and parent_scope != alias_parent and not parent_scope.startswith(alias_parent + "-"):
                continue
            parent_scope = parent_scope or alias_parent
        elif not normalized or _normalize_admin_text(alias) != normalized:
            continue
        if isinstance(target, dict) and target.get("admin_level") is not None:
            if any(hint is not None and hint != target["admin_level"]
                   for hint in (admin_level_hint, explicit_text_level)):
                continue
        if isinstance(target, dict) and target.get("clarify") and not parent_scope and admin_level_hint is None:
            return target, parent_scope, target["clarify"]
        matched_alias = target
        break
    return matched_alias, parent_scope, None


def resolve_admin_text_to_loc_id(
    query: str,
    *,
    country_hint: str | None = None,
    admin_level_hint: int | None = None,
    parent_loc_id: str | None = None,
) -> dict[str, Any]:
    """Resolve admin text to a loc_id.

    A parent scope can come from parent_loc_id, from a subdivision country_hint
    such as "USA-OR", or from the text itself ("Washington County, Oregon",
    "Fairfax County, VA"). Ambiguous names that no parent narrows return their
    candidates instead of a guess.
    """
    value = str(query or "").strip()
    if not value:
        return {"query": value, "error": "query is required", "matches": {}}
    hint_text = str(country_hint or "").strip().upper()
    if re.fullmatch(r"[A-Z]{3}-[A-Z0-9-]+", hint_text):
        parent_loc_id = parent_loc_id or hint_text
        country_hint = hint_text[:3]
    parent_scope = str(parent_loc_id or "").strip().upper() or None
    ambiguous: list[dict[str, Any]] = []

    def in_parent(loc_id: Any) -> bool:
        return not parent_scope or str(loc_id or "").upper().startswith(parent_scope + "-")

    postal_match = _resolve_us_zip_to_stack(value)
    if postal_match.get("match_type") == "postal_code":
        return postal_match

    if _LOC_ID_RE.match(value) and "-" in value:
        family = classify_loc_id_family(value)
        if family == "event_or_entity":
            return {
                "query": value,
                "match_type": "non_geometry_identifier",
                "matches": {},
                "deepest_resolved_loc_id": None,
                "deepest_resolved_admin_level": None,
                "should_persist_deepest_loc_id": False,
                "loc_id_family": family,
                "error": "non-geometry identifier requires exact event or entity routing",
            }
        loc_id = translate_geometry_id_to_local_id(value)
        admin_level = infer_admin_level_from_loc_id(loc_id)
        key = _level_key(admin_level)
        entry = _build_match_entry(
            loc_id,
            admin_level=admin_level,
            method="loc_id_passthrough",
            source_loc_id=value,
        )
        return {
            "query": value,
            "match_type": "direct_loc_id",
            "loc_id_family": family,
            "matches": {key: entry} if key else {},
            "deepest_resolved_loc_id": loc_id,
            "deepest_resolved_admin_level": key,
            "should_persist_deepest_loc_id": True,
        }

    standardizer: NameStandardizer | None = None

    def get_standardizer() -> NameStandardizer:
        nonlocal standardizer
        if standardizer is None:
            standardizer = _get_name_standardizer()
        return standardizer

    country = str(country_hint or "").strip().upper() or None

    explicit_text_level = _explicit_admin_level_from_text(value)
    matched_alias, parent_scope, clarification = reviewed_admin_alias(
        value, country, admin_level_hint, parent_scope)
    if clarification:
        return {"query": value, "matches": {}, "error_code": "needs_clarification",
                "error": clarification, "should_persist_deepest_loc_id": False}
    matched_name = (matched_alias.get("name") if isinstance(matched_alias, dict) else matched_alias) or value
    alias_level = matched_alias.get("admin_level") if isinstance(matched_alias, dict) else None
    effective_level_hint = admin_level_hint if admin_level_hint is not None else (
        explicit_text_level if explicit_text_level is not None else alias_level
    )

    admin_only = isinstance(matched_alias, dict) and matched_alias.get("admin_only")
    historical = isinstance(matched_alias, dict) and matched_alias.get("historical")

    def place_result(lookup_name: str = matched_name, *, exact_only: bool = False) -> dict[str, Any] | None:
        if admin_only:
            return None
        try:
            place = place_candidates(country, lookup_name, parent_loc_id=parent_scope)
        except Exception as exc:
            # A broken published graph is reported on this item, not hidden
            # and not allowed to fail the caller's whole batch.
            return {
                "query": value,
                "match_type": "populated_place",
                "matches": {},
                "deepest_resolved_loc_id": None,
                "deepest_resolved_admin_level": None,
                "should_persist_deepest_loc_id": False,
                "error": f"place name lookup failed for {country}: {exc}",
                "error_code": "place_lookup_failed",
            }
        if place.get("status") == "matched":
            match = place["match"]
            if exact_only and match.get("name_match_strength") != "exact":
                return None
            loc_id = str(match["loc_id"])
            prefix = re.split(r"-(?:PLACE|URBAN)-", loc_id, maxsplit=1)[0]
            lookup_parent = parent_scope or (prefix if prefix != loc_id and "-" in prefix else None)
            return {
                "query": value,
                "match_type": "populated_place",
                **({"historical_name": True} if historical else {}),
                "loc_id_family": classify_loc_id_family(loc_id),
                "matches": {},
                "deepest_resolved_loc_id": loc_id,
                "deepest_resolved_admin_level": None,
                "deepest_resolved_family": match.get("family"),
                "should_persist_deepest_loc_id": True,
                **({"parent_loc_id": lookup_parent, "parent_basis": "name_lookup_scope"} if lookup_parent else {}),
                **({"source_vintage": match["source_vintage"]} if match.get("source_vintage") else {}),
                "place": {key: val for key, val in match.items() if key != "loc_id"},
            }
        if place.get("status") == "ambiguous":
            candidates = [row for row in place["candidates"]
                          if not exact_only or row.get("name_match_strength") == "exact"]
            ambiguous.extend(candidates[:25])
        return None

    # Every country resolves names the same way: the catalog-selected spine,
    # then the country graph's city and urban-area names. An unqualified
    # name can match several levels. A parent scope starts below the parent.
    # The graph is the only name source inside a country. A published spine
    # level without names fails explicitly instead of letting a same-named
    # city answer for it.
    within_country = bool(country) and effective_level_hint != 0
    if within_country:
        if effective_level_hint is None:
            try:
                areas = polygon_candidates(country, value, parent_scope)
            except Exception as exc:
                return {"query": value, "matches": {}, "should_persist_deepest_loc_id": False,
                        "error_code": "place_lookup_failed", "error": f"Family lookup failed for {country}: {exc}"}
            if areas is not None:
                result = {"query": value, "match_type": "family_name", "matches": {},
                          "should_persist_deepest_loc_id": len(areas) == 1}
                if len(areas) == 1:
                    area = areas[0]
                    return {**result, "deepest_resolved_loc_id": area["loc_id"],
                            "deepest_resolved_family": area["family"], "source_vintage": area["source_vintage"],
                            "place": {k: v for k, v in area.items() if k != "loc_id"}}
                return {**result, "error": "Multiple areas match." if areas else "No matching area in the selected edition.",
                        "candidates": areas[:25], "candidate_count": len(areas), "candidates_truncated": len(areas) > 25}
        if effective_level_hint is not None:
            spine_levels: list[int] | None = [int(effective_level_hint)]
        elif parent_scope:
            parent_level = infer_admin_level_from_loc_id(parent_scope) or 0
            spine_levels = [parent_level + 1, parent_level + 2, parent_level + 3]
        else:
            spine_levels = None
        try:
            spine = spine_candidates(country, matched_name, levels=spine_levels, parent_loc_id=parent_scope,
                                     include_all_levels=effective_level_hint is None)
            if isinstance(matched_alias, dict) and matched_alias.get("also_admin"):
                choices = {}
                for name, level, *scope in matched_alias["also_admin"]:
                    if effective_level_hint is not None and level != effective_level_hint:
                        continue
                    if scope and parent_scope and not parent_scope.startswith(scope[0] + "-") and parent_scope != scope[0]:
                        continue
                    result = spine_candidates(country, name, levels=[level],
                                              parent_loc_id=parent_scope or (scope[0] if scope else None))
                    if result.get("status") in {"no_source", "level_not_served", "names_missing"}:
                        raise LookupError("Cannot verify alternate administrative names")
                    for item in result.get("candidates", []) or [result.get("match")]:
                        if item:
                            choices[item["loc_id"]] = item
                if choices:
                    for item in spine.get("candidates", []) or [spine.get("match")]:
                        if item:
                            choices[item["loc_id"]] = item
                    if len(choices) == 1:
                        choice = next(iter(choices.values()))
                        if effective_level_hint is None:
                            places = place_candidates(country, value, parent_loc_id=parent_scope)
                            if places.get("status") == "matched":
                                choices[places["match"]["loc_id"]] = places["match"]
                            elif places.get("status") == "ambiguous":
                                choices.update({r["loc_id"]: r for r in places["candidates"]})
                        spine = ({"status": "matched", "match": choice, "strength": "exact"} if len(choices) == 1
                                 else {"status": "ambiguous", "candidates": list(choices.values()),
                                       "places_included": True})
                    else:
                        spine = {"status": "ambiguous", "candidates": list(choices.values())}
            if isinstance(matched_alias, dict) and matched_alias.get("include_literal"):
                # Some official names are also short names for a different unit.
                literal = spine_candidates(country, value, levels=spine_levels, parent_loc_id=parent_scope,
                                           include_all_levels=effective_level_hint is None)
                choices = {}
                for result in (literal, spine):
                    if result.get("status") not in {"matched", "ambiguous"}:
                        return {"query": value, "matches": {}, "should_persist_deepest_loc_id": False,
                                "error_code": "name_source_unavailable",
                                "error": "Cannot verify all known interpretations. Use a qualified name or ID."}
                    for row in ([result["match"]] if result["status"] == "matched" else result["candidates"]):
                        choices[row["loc_id"]] = row
                if len(choices) > 1:
                    spine = {"status": "ambiguous", "candidates": list(choices.values())}
        except Exception as exc:
            return {
                "query": value,
                "match_type": "direct_admin_name",
                "matches": {},
                "deepest_resolved_loc_id": None,
                "deepest_resolved_admin_level": None,
                "should_persist_deepest_loc_id": False,
                "error": f"admin name lookup failed for {country}: {exc}",
                "error_code": "spine_lookup_failed",
            }
        if (admin_level_hint is None and explicit_text_level is not None and alias_level is None
                and spine.get("strength") != "exact"):
            # A suffix can occur within an official place name. An exact
            # publisher alias outranks an inferred level and a stripped match.
            placed = place_result(exact_only=True)
            if placed and not placed.get("error"):
                return placed
        if spine.get("status") == "level_not_served" and effective_level_hint is not None:
            return {"query": value, "match_type": "direct_admin_name", "matches": {},
                    "deepest_resolved_loc_id": None, "deepest_resolved_admin_level": None,
                    "should_persist_deepest_loc_id": False, "error_code": "admin_level_unavailable",
                    "error": f"The selected {country} name index ends at Admin {spine['max_level']}. "
                             f"It cannot check Admin {effective_level_hint}."}
        if spine.get("status") == "no_source":
            return {
                "query": value,
                "match_type": "direct_admin_name",
                "matches": {},
                "deepest_resolved_loc_id": None,
                "deepest_resolved_admin_level": None,
                "should_persist_deepest_loc_id": False,
                "error": f"no published admin name source is available for {country}",
                "error_code": "name_source_unavailable",
            }
        if spine.get("status") == "matched":
            from .admin_spine_query import _layout_manifest, layout_available

            years = (_layout_manifest(country).get("source_years_by_level") or {}) if layout_available(country) else {}
            row = spine["match"]
            related_place = None
            if effective_level_hint is None:
                try:
                    alternatives = polygon_candidates(country, matched_name, parent_scope, alternative=True)
                except Exception as exc:
                    return {"query": value, "matches": {}, "should_persist_deepest_loc_id": False,
                            "error_code": "place_lookup_failed", "error": f"Family lookup failed for {country}: {exc}"}
                if alternatives:
                    choices = [{**row, "family": f"admin_{row['admin_level']}"}, *alternatives]
                    return {"query": value, "match_type": "direct_admin_name", "matches": {},
                            "error": "The name matches a statistical area and a locality.",
                            "candidate_count": len(choices), "candidates": choices[:25],
                            "candidates_truncated": len(choices) > 25, "should_persist_deepest_loc_id": False}
            if int(row["admin_level"]) == 1 and effective_level_hint is None:
                prior_candidates = len(ambiguous)
                placed = place_result()
                matched_places = ambiguous[prior_candidates:]
                if placed and not placed.get("error") and placed["place"].get("name_match_strength") in {"exact", "short_form"}:
                    matched_places.append({"loc_id": placed["deepest_resolved_loc_id"], **placed["place"]})
                if matched_places:
                    candidates = [{**row, "family": "admin_1"}, *matched_places]
                    return {"query": value, "match_type": "direct_admin_name", "matches": {},
                            "error": "The name matches an administrative area and a place.",
                            "candidate_count": len(candidates), "candidates": candidates[:25],
                            "candidates_truncated": len(candidates) > 25}
            if int(row["admin_level"]) >= 2:
                prior_candidates = len(ambiguous)
                short_keys = name_keys(value)["stripped"]
                lookup_name = short_keys[0] if effective_level_hint is not None and short_keys else matched_name
                placed = place_result(lookup_name)
                if (effective_level_hint is None and spine.get("strength") == "stripped"
                        and placed and not placed.get("error")
                        and placed["place"].get("name_match_strength") in {"exact", "short_form"}):
                    place_name = placed["place"].get("name")
                    alternative = spine_candidates(country, f"{place_name} city", levels=[2],
                                                   parent_loc_id=parent_scope) if place_name else {}
                    alternate = alternative.get("match") or {}
                    if alternative.get("strength") == "exact" and str(alternate.get("name") or "").lower().endswith(" city"):
                        placed["related_county_equivalent"] = {
                            "loc_id": alternate["loc_id"], "name": alternate["name"],
                            "family": "admin_2", "basis": "same_name_independent_city",
                            **({"source_year": years["2"]} if type(years.get("2")) is int else {}),
                        }
                    return placed
                if placed and not placed.get("error"):
                    related_place = _related_place(row, {
                        **placed["place"], "loc_id": placed["deepest_resolved_loc_id"],
                    })
                if (effective_level_hint is None and spine.get("strength") == "stripped"
                        and len(ambiguous) > prior_candidates):
                    candidates = [{**row, "family": f"admin_{row['admin_level']}"}, *ambiguous[prior_candidates:]]
                    return {"query": value, "match_type": "direct_admin_name", "matches": {},
                            "error": "The name matches multiple places or an administrative area.",
                            "candidates": candidates[:25], "candidate_count": len(candidates),
                            "candidates_truncated": len(candidates) > 25}
            entry = _build_match_entry(
                str(row["loc_id"]),
                admin_level=int(row["admin_level"]),
                name=row.get("name"),
                method="graph_name_lookup",
                source_loc_id=str(row["loc_id"]),
            )
            entry.update({k: row[k] for k in ("source_name", "municipality_code", "municipality_code_system") if k in row})
            key = _level_key(entry["admin_level"])
            source_year = years.get(str(entry["admin_level"]))
            return {
                "query": value,
                "match_type": "direct_admin_name",
                "matches": {key: entry} if key else {},
                "deepest_resolved_loc_id": entry["loc_id"],
                "deepest_resolved_admin_level": key,
                **({"source_year": source_year} if type(source_year) is int else {}),
                **({"parent_loc_id": row["parent_loc_id"]} if row.get("parent_loc_id") else {}),
                **({"parent_name": row["parent_name"]} if row.get("parent_name") else {}),
                **({"historical_name": True} if historical else {}),
                **({"related_place": related_place} if related_place else {}),
                "should_persist_deepest_loc_id": True,
            }
        if spine.get("status") == "ambiguous":
            ambiguous.extend(spine["candidates"])
            if effective_level_hint is None and not spine.get("places_included"):
                placed = place_result()
                if placed and not placed.get("error"):
                    ambiguous.append({"loc_id": placed["deepest_resolved_loc_id"], **placed["place"]})
        elif spine.get("status") == "names_missing":
            return {
                "query": value,
                "match_type": "direct_admin_name",
                "matches": {},
                "deepest_resolved_loc_id": None,
                "deepest_resolved_admin_level": None,
                "should_persist_deepest_loc_id": False,
                "error": (
                    f"the published {country} release has no names at admin levels "
                    f"{', '.join(str(level) for level in spine.get('levels') or [])}; "
                    "name lookup cannot match them"
                ),
                "error_code": "release_names_missing",
            }
        elif effective_level_hint is None and (parent_scope or "," not in value):
            placed = place_result()
            if placed:
                return placed

    # Country names (Admin 0) when no country scope is given.
    if not within_country and not ambiguous:
        guidance = country_scope_guidance(value)
        if guidance:
            return {"query": value, "matches": {}, "error": guidance,
                    "error_code": "reference_ambiguous", "should_persist_deepest_loc_id": False}
        resolved = get_standardizer().get_loc_id_from_name(value, country=country, admin_level=0)
        entry = (
            _build_match_entry(
                translate_geometry_id_to_local_id(resolved),
                admin_level=0,
                method="name_lookup",
                source_loc_id=resolved,
            )
            if resolved
            else resolve_country_name(value)
        )
        if entry is not None:
            return {
                "query": value,
                "match_type": "direct_admin_name",
                "matches": {"admin_0": entry},
                "deepest_resolved_loc_id": entry.get("loc_id"),
                "deepest_resolved_admin_level": "admin_0",
                "should_persist_deepest_loc_id": True,
            }

    # "Name, Parent[, Grandparent...]": resolve top-down, biggest region first
    # (the last part), then each part inside the one before it.
    if "," in value:
        parts = [part.strip() for part in value.split(",") if part.strip()]
        scope: str | None = None
        for index, part in enumerate(reversed(parts[1:])):
            if scope is None:
                # The outermost part is usually a state or province ("Oregon"
                # must not become Oregon County, Missouri), so try admin 1 first.
                step = resolve_admin_text_to_loc_id(part, country_hint=country, admin_level_hint=1)
                # A capital and a province can share a short name. Use the child
                # to disambiguate only when every possible parent was searched.
                options = step.get("candidates") or []
                if (len(parts) == 2 and 1 < len(options) <= 5 and not step.get("candidates_truncated")
                        and all(row.get("admin_level") == 1 and row.get("loc_id") for row in options)):
                    hits = []
                    for row in options:
                        parent = row["loc_id"]
                        if parent_scope and parent_scope != parent and not parent_scope.startswith(parent + "-"):
                            continue
                        child = resolve_admin_text_to_loc_id(
                            parts[0], country_hint=country, parent_loc_id=parent_scope or parent,
                            admin_level_hint=admin_level_hint)
                        if child.get("deepest_resolved_loc_id") and not child.get("error"):
                            hits.append((parent_scope or parent, child))
                        elif (child.get("candidates") or child.get("error_code") or child.get("matches")
                              or child.get("error") != "no direct admin-name match found"):
                            break
                    else:
                        if len(hits) == 1:
                            parent, child = hits[0]
                            return {**child, "query": value, "parent_loc_id": parent,
                                    "parent_basis": "name_lookup_scope"}
                if not step.get("deepest_resolved_loc_id") or step.get("error"):
                    step = resolve_admin_text_to_loc_id(part, country_hint=country)
            else:
                step = resolve_admin_text_to_loc_id(part, country_hint=country, parent_loc_id=scope)
            if not step.get("deepest_resolved_loc_id") or step.get("error"):
                scope = None
                break
            scope = str(step["deepest_resolved_loc_id"])
        if scope and parent_scope:
            # A client may send both "City, State" and a subdivision hint.
            # Reconcile resolved hierarchy IDs, never strip an unchecked suffix.
            if parent_scope.startswith(scope + "-"):
                scope = parent_scope
            elif scope != parent_scope and not in_parent(scope):
                return {
                    "query": value, "match_type": "direct_admin_name", "matches": {},
                    "deepest_resolved_loc_id": None, "deepest_resolved_admin_level": None,
                    "should_persist_deepest_loc_id": False,
                    "error": f"The named parent {scope} conflicts with the supplied scope {parent_scope}.",
                    "error_code": "conflicting_parent_scope",
                }
        if scope and len(parts) > 1:
            scoped = resolve_admin_text_to_loc_id(
                parts[0],
                country_hint=country,
                admin_level_hint=admin_level_hint,
                parent_loc_id=scope,
            )
            if scoped.get("deepest_resolved_loc_id") and not scoped.get("error"):
                scoped["query"] = value
                scoped["parent_loc_id"] = scope
                scoped["parent_basis"] = "name_lookup_scope"
                return scoped
            if scoped.get("candidates"):
                ambiguous.extend(scoped["candidates"])

    result = {
        "query": value,
        "match_type": "direct_admin_name",
        "matches": {},
        "deepest_resolved_loc_id": None,
        "deepest_resolved_admin_level": None,
        "should_persist_deepest_loc_id": False,
        "error": ((matched_alias.get("on_miss") if isinstance(matched_alias, dict) else None)
                  or "no direct admin-name match found"),
    }
    if not ambiguous and isinstance(matched_alias, dict) and matched_alias.get("on_miss"):
        result["error_code"] = "needs_clarification"
    if ambiguous:
        seen: set[str] = set()
        candidates = []
        for candidate in ambiguous:
            loc_id = str(candidate.get("loc_id") or "")
            if loc_id and loc_id not in seen:
                seen.add(loc_id)
                candidates.append(candidate)
        try:
            coextensive = coextensive_admin_name_pair(country, candidates) if country else None
        except Exception:
            coextensive = None
        if coextensive:
            parent, child = coextensive
            if len(candidates) == 2:
                level = child["admin_level"]
                entry = _build_match_entry(child["loc_id"], admin_level=level, name=child.get("name"),
                                           method="same_area", source_loc_id=child["loc_id"])
                return {"query": value, "match_type": "same_area", "matches": {_level_key(level): entry},
                        "deepest_resolved_loc_id": child["loc_id"], "deepest_resolved_admin_level": _level_key(level),
                        "same_area": [parent], "should_persist_deepest_loc_id": True}
            candidates = [({**row, "same_area": [parent]} if row is child else row)
                          for row in candidates if row is not parent]
        result["candidates"] = candidates[:25]
        result["candidate_count"] = len(candidates)
        result["candidates_truncated"] = len(candidates) > len(result["candidates"])
        result["error"] = (
            "Multiple places match. Choose the intended geography using admin_level_hint "
            "or narrow the search with a parent region in the name or country_hint."
        )
        if (admin_level_hint is not None or (isinstance(matched_alias, dict) and matched_alias.get("include_literal"))):
            result["error"] = "Several places share this name and level. Choose a candidate loc_id explicitly."
    return result


def resolve_point_to_loc_id_stack(
    lon: float,
    lat: float,
    *,
    include_geometry: bool = False,
) -> dict[str, Any]:
    requested_lon = float(lon)
    requested_lat = float(lat)
    normalized_lon = normalize_geometry_longitude(requested_lon)
    raw = legacy_resolve_point_to_location(normalized_lon, requested_lat, include_geometry=include_geometry)
    if not isinstance(raw, dict):
        return _attach_requested_point(
            {"point": {"lon": normalized_lon, "lat": requested_lat}, "error": "point resolver returned invalid payload"},
            lon=requested_lon,
            lat=requested_lat,
            normalized_lon=normalized_lon,
        )
    if raw.get("error"):
        marine_result = resolve_point_to_marine_stack(
            normalized_lon, requested_lat, include_geometry=include_geometry,
            geometry_loader=get_selection_geometries,
        )
        if marine_result is not None:
            return _attach_requested_point(marine_result, lon=requested_lon, lat=requested_lat, normalized_lon=normalized_lon)
        return _attach_requested_point(raw, lon=requested_lon, lat=requested_lat, normalized_lon=normalized_lon)

    matches: dict[str, dict[str, Any]] = {}
    for item in raw.get("stack") or []:
        source_loc_id = str(item.get("loc_id") or "").strip()
        if not source_loc_id:
            continue
        local_loc_id = translate_geometry_id_to_local_id(source_loc_id)
        admin_level = item.get("admin_level")
        resolved_level = int(admin_level) if admin_level is not None else infer_admin_level_from_loc_id(local_loc_id)
        key = _level_key(resolved_level)
        if not key:
            continue
        matches[key] = _build_match_entry(
            local_loc_id,
            admin_level=resolved_level,
            name=item.get("name"),
            method="point_containment",
            source_loc_id=source_loc_id,
        )

    matched = raw.get("matched") or {}
    deepest_source_loc_id = str(matched.get("loc_id") or "").strip()
    deepest_local_loc_id = translate_geometry_id_to_local_id(deepest_source_loc_id) if deepest_source_loc_id else None
    deepest_level = matched.get("admin_level")
    deepest_level = int(deepest_level) if deepest_level is not None else infer_admin_level_from_loc_id(deepest_local_loc_id)

    if deepest_local_loc_id and deepest_level is not None:
        for level_value, loc_id_value in _iter_parent_chain(deepest_local_loc_id, 3):
            key = _level_key(level_value)
            if not key or key in matches:
                continue
            matches[key] = _build_match_entry(
                loc_id_value,
                admin_level=level_value,
                name=_resolve_local_deep_geometry_name(loc_id_value, level_value),
                method="derived_parent_chain",
                canonical_match=True,
            )

        deepest_key = _level_key(deepest_level)
        if deepest_key:
            existing = matches.get(deepest_key)
            name = (existing or {}).get("name") or matched.get("name")
            matches[deepest_key] = _build_match_entry(
                deepest_local_loc_id,
                admin_level=deepest_level,
                name=name,
                method=(existing or {}).get("method") or "point_containment",
                source_loc_id=deepest_source_loc_id or deepest_local_loc_id,
            )

    ordered_matches = {
        key: matches[key]
        for key in sorted(matches.keys(), key=lambda value: int(value.split("_", 1)[1]))
    }

    normalized_stack = [
        {
            "loc_id": entry["loc_id"],
            "name": entry.get("name"),
            "admin_level": int(entry["admin_level"]),
        }
        for entry in ordered_matches.values()
    ]
    deepest_entry = ordered_matches.get(_level_key(deepest_level) or "")
    join_keys = {
        f"{key}_loc_id": entry["loc_id"]
        for key, entry in ordered_matches.items()
        if entry.get("loc_id")
    }

    result = {
        "resolution_schema_version": "1.0.0",
        "point": raw.get("point") or {"lon": float(lon), "lat": float(lat)},
        "country": raw.get("country"),
        "matched": {
            "loc_id": deepest_local_loc_id,
            "name": (deepest_entry or {}).get("name") or matched.get("name"),
            "admin_level": int(deepest_level) if deepest_level is not None else None,
            "country_name": (raw.get("country") or {}).get("name"),
            "iso3": (raw.get("country") or {}).get("loc_id") or matched.get("iso3"),
        },
        "stack": normalized_stack,
        "matches": ordered_matches,
        "deepest_resolved_loc_id": deepest_local_loc_id,
        "deepest_resolved_admin_level": _level_key(deepest_level),
        # Flat, stable columns for CSV/Parquet/manual joins. Consumers do not
        # need geometry—or an LLM—to recover every maintained admin grain from
        # a coordinate result.
        "join_keys": join_keys,
        "join_grain": _level_key(deepest_level),
        "overlap_families": raw.get("overlap_families") or [],
        "should_persist_deepest_loc_id": bool(deepest_local_loc_id),
        "legacy_payload": raw,
    }
    if include_geometry and "geojson" in raw:
        result["geojson"] = raw["geojson"]
    return _attach_requested_point(result, lon=requested_lon, lat=requested_lat, normalized_lon=normalized_lon)


