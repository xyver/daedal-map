"""Identify unknown geography identifiers against maintained identity indexes.

This is the discovery step immediately before ``resolve_reference``.  It works
only from identifier formats and maintained reference/equivalence indexes.
Geometry availability belongs to the shape tools and is deliberately not read
here.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any, Callable

from .external_reference_adapters import (
    GERS_SYSTEM,
    ExternalReferenceUnavailable,
    admitted_external_adapters,
    external_equivalence_matches,
    external_system_aliases,
    identifier_matches,
    get_external_adapter,
)
from .family_admin_crosswalk import admin_level_name


US_CENSUS_GEOID_SYSTEM = "us_census_geoid"


class IdentificationCancelled(RuntimeError):
    """Raised cooperatively when the caller no longer needs identification."""


def _cancel_point(cancelled: Callable[[], bool] | None) -> None:
    if cancelled and cancelled():
        raise IdentificationCancelled("reference identification cancelled")

US_STATE_FIPS_TO_ABBR = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA",
    "08": "CO", "09": "CT", "10": "DE", "11": "DC", "12": "FL",
    "13": "GA", "15": "HI", "16": "ID", "17": "IL", "18": "IN",
    "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME",
    "24": "MD", "25": "MA", "26": "MI", "27": "MN", "28": "MS",
    "29": "MO", "30": "MT", "31": "NE", "32": "NV", "33": "NH",
    "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
    "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI",
    "45": "SC", "46": "SD", "47": "TN", "48": "TX", "49": "UT",
    "50": "VT", "51": "VA", "53": "WA", "54": "WV", "55": "WI",
    "56": "WY", "60": "AS", "66": "GU", "69": "MP", "72": "PR",
    "78": "VI",
}

_SYSTEM_ALIASES = {
    **external_system_aliases(),
    "loc_id": "daedalmap.loc_id",
    "locid": "daedalmap.loc_id",
    "daedalmap": "daedalmap.loc_id",
    "daedalmap_loc_id": "daedalmap.loc_id",
    "geoid": US_CENSUS_GEOID_SYSTEM,
    "census_geoid": US_CENSUS_GEOID_SYSTEM,
    "census_2020_geoid": US_CENSUS_GEOID_SYSTEM,
    "us_census_2020_geoid": US_CENSUS_GEOID_SYSTEM,
    "fips": US_CENSUS_GEOID_SYSTEM,
    "us_fips": US_CENSUS_GEOID_SYSTEM,
    "census_fips": US_CENSUS_GEOID_SYSTEM,
    "zip": "overlay_zcta",
    "zcta": "overlay_zcta",
    "usa.census.2020.zcta5.geoid": "overlay_zcta",
    "nws_zone": "overlay_nws_public_zone",
    "nws_fire": "overlay_nws_fire_weather_zone",
}


def normalize_identifier_system(value: Any) -> str:
    text = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    return _SYSTEM_ALIASES.get(text, text)


def _identifier_shape(value: str) -> str:
    return "".join("9" if char.isdigit() else "A" if char.isalpha() else char
                   for char in value)


def census_geoid_level(value: Any) -> str | None:
    text = str(value or "").strip()
    if not text.isdigit() or text[:2] not in US_STATE_FIPS_TO_ABBR:
        return None
    return {2: "admin_1", 5: "admin_2", 11: "admin_3", 12: "admin_4", 15: "admin_5"}.get(len(text))


def invalid_census_geoid_message(value: Any) -> str:
    text = str(value or "").strip()
    if text.isdigit() and len(text) in {2, 5, 11, 12, 15} and text[:2] not in US_STATE_FIPS_TO_ABBR:
        return f"unrecognized US state or territory FIPS prefix: {text[:2]}"
    return "expected a 2, 5, 11, 12, or 15 digit US Census GEOID"


def census_geoid_to_loc_id(value: Any) -> str | None:
    text = str(value or "").strip()
    level = census_geoid_level(text)
    if not level:
        return None
    state = US_STATE_FIPS_TO_ABBR[text[:2]]
    if level == "admin_1":
        return f"USA-{state}"
    county = text[2:5]
    if level == "admin_2":
        return f"USA-{state}-{county}"
    tract = text[5:11]
    if level == "admin_3":
        return f"USA-{state}-{county}-{tract}"
    block_group = text[11]
    if level == "admin_4":
        return f"USA-{state}-{county}-{tract}-{block_group}"
    return f"USA-{state}-{county}-{tract}-{block_group}-{text[11:15]}"


def _expected_level(value: Any) -> str | None:
    if value in (None, ""):
        return None
    try:
        return admin_level_name(value)
    except Exception:
        return str(value).strip().lower().replace(" ", "_")


#: Evidence strength per detection method, strongest first. Used only to pick
#: between candidates that already agree about the referent.
_METHOD_RANK = {
    "typed_external_equivalence": 0,
    "exact_identifier_crosswalk": 0,
    "exact_identifier_lookup": 1,
    "reference_graph_exact_alias": 2,
    "loc_id_passthrough": 3,
}


def _admin_route_metadata_for_loc_ids(loc_ids: list[str]) -> dict[str, dict[str, Any]]:
    """Read admin level and deep-shard ownership from country route indexes."""
    grouped: dict[str, list[str]] = defaultdict(list)
    for loc_id in dict.fromkeys(loc_ids):
        if loc_id:
            grouped[loc_id.split("-", 1)[0]].append(loc_id)
    found: dict[str, dict[str, Any]] = {}
    try:
        from .admin_spine_query import load_route_rows_by_loc_ids

        for country, values in grouped.items():
            route_rows = load_route_rows_by_loc_ids(country, values)
            for row in route_rows.to_dict("records"):
                loc_id = str(row.get("loc_id") or "")
                if loc_id:
                    found[loc_id] = row
    except Exception:
        pass
    return found


def _identity_metadata_for_loc_ids(loc_ids: list[str]) -> dict[str, dict[str, Any]]:
    """Read bounded identity metadata without letting one country poison peers."""
    try:
        from .reference_graph import identities
    except Exception:
        return {}
    grouped: dict[str, list[str]] = defaultdict(list)
    for loc_id in dict.fromkeys(loc_ids):
        if loc_id:
            grouped[loc_id.split("-", 1)[0]].append(loc_id)
    # Admin identity metadata is already encoded in each country's compact
    # route index. Sidechain identities absent from the spine retain the graph
    # fallback because full reference-system identification may need them.
    found = _admin_route_metadata_for_loc_ids(loc_ids)
    for values in grouped.values():
        missing_values = [loc_id for loc_id in values if loc_id not in found]
        if not missing_values:
            continue
        try:
            found.update({str(row.get("loc_id") or ""): row for row in identities(missing_values)})
        except Exception:
            continue
    missing = [loc_id for loc_id in dict.fromkeys(loc_ids) if loc_id and loc_id not in found]
    if missing:
        try:
            from .reference_graph import identity

            for loc_id in missing[:100]:
                row = identity(loc_id)
                if row:
                    found[loc_id] = row
        except Exception:
            pass
    return found


def _candidates_resolve_alike(candidates: list[dict[str, Any]]) -> bool:
    """True when every candidate maps every identifier to the same loc_ids.

    Several systems recognizing one identifier is only ambiguous when they
    disagree about what it refers to. A five-digit US county code is matched by
    both the census GEOID adapter and the reference graph's native admin id, and
    both return ``USA-NY-061`` - the caller already has an unambiguous answer, so
    asking them to choose between two names for it produces the same loc_id
    whichever they pick.
    """
    if len(candidates) < 2:
        return True
    baseline: dict[str, tuple[str, ...]] | None = None
    for candidate in candidates:
        resolved = {
            str(row.get("identifier")): tuple(sorted(str(item) for item in row.get("loc_ids") or []))
            for row in candidate.get("sample_matches") or []
        }
        if not resolved:
            return False
        if baseline is None:
            baseline = resolved
        elif resolved != baseline:
            return False
    return baseline is not None


def _usa_candidate_groups(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Present exact USA aliases by referent, retaining every source-system name."""
    grouped: dict[tuple[tuple[str, tuple[str, ...]], ...], list[dict[str, Any]]] = {}
    for candidate in candidates:
        signature = tuple(sorted(
            (str(row.get("identifier")), tuple(sorted(str(loc_id) for loc_id in row.get("loc_ids") or [])))
            for row in candidate.get("sample_matches") or []
        ))
        if not signature:
            continue
        grouped.setdefault(signature, []).append(candidate)
    result = []
    for rows in grouped.values():
        def preference(row: dict[str, Any]) -> tuple[int, int, str]:
            system = str(row.get("system") or "")
            years = [int(year) for year in re.findall(r"(?:19|20)\d{2}", system)]
            return (
                0 if system == US_CENSUS_GEOID_SYSTEM else
                1 if system == "admin.native_id" else 2,
                -max(years or [0]), system,
            )
        preferred = min(rows, key=preference)
        system = str(preferred.get("system") or "")
        if any(str(row.get("system") or "") == US_CENSUS_GEOID_SYSTEM for row in rows):
            label, kind = "County (Census GEOID)", "county"
        elif ".sldl." in system:
            label, kind = "State legislative lower district", "state_legislative_lower"
        elif ".sldu." in system:
            label, kind = "State legislative upper district", "state_legislative_upper"
        elif system == "overlay_zcta":
            label, kind = "ZIP Code Tabulation Area (ZCTA)", "postal_area"
        else:
            label, kind = system.replace(".", " ").replace("_", " ").strip().title(), "other"
        result.append({
            "system": system, "label": label, "geography_type": kind,
            **({"hierarchy_warning": (
                "The published district loc_id embeds an Admin path; that path does not prove "
                "county or tract containment. Use district identity and geometry for location."
            )} if kind in {"state_legislative_lower", "state_legislative_upper"} else {}),
            "systems": [str(row.get("system") or "") for row in rows],
            "source_vintages": sorted({
                year for row in rows
                for year in re.findall(r"(?:19|20)\d{2}", str(row.get("system") or ""))
            } | ({"2020"} if any(str(row.get("system") or "") == US_CENSUS_GEOID_SYSTEM
                                 for row in rows) else set())),
            "geo_levels": preferred.get("geo_levels") or [],
            "match_rate": preferred.get("match_rate"),
            "matched_identifiers": preferred.get("match_count"),
            "sample_matches": preferred.get("sample_matches") or [],
        })
    return result


def _verified_loc_ids(values: list[str]) -> set[str]:
    if not values:
        return set()
    from .reference_exchange import verify_loc_ids

    return verify_loc_ids(values)


def _candidate(
    *,
    system: str,
    identifiers: list[str],
    matches: dict[str, list[str]],
    levels: dict[str, str] | None = None,
    method: str,
    expected_vintage: str | None = None,
    country_scope: str = "",
) -> dict[str, Any]:
    matched_identifiers = [value for value in identifiers if matches.get(value)]
    loc_ids = list(dict.fromkeys(loc_id for value in matched_identifiers for loc_id in matches[value]))
    level_values = sorted({level for level in (levels or {}).values() if level})
    sample_matches = [
        {
            "identifier": value,
            "loc_ids": matches[value][:5],
            "geo_level": (levels or {}).get(value),
        }
        # Identification calls are already bounded (100 values on the public
        # surface). Return every checked sample match so browser previews can
        # draw the exact same evidence the user reviewed instead of a second,
        # smaller subset.
        for value in matched_identifiers[:100]
    ]
    return {
        "system": system,
        "method": method,
        "match_count": len(matched_identifiers),
        "unmatched_count": len(identifiers) - len(matched_identifiers),
        "match_rate": round(len(matched_identifiers) / len(identifiers), 6) if identifiers else 0.0,
        "ambiguous_identifier_count": sum(1 for value in matched_identifiers if len(matches[value]) > 1),
        "geo_levels": level_values,
        "loc_id_resolvable": bool(loc_ids),
        "expected_vintage_supported": (
            expected_vintage in {"2020", "census_2020"}
            if system == US_CENSUS_GEOID_SYSTEM and expected_vintage
            else None
        ),
        "sample_matches": sample_matches,
        # Retained only while candidates from the same reference system are
        # reconciled. These are removed from the public response below.
        "_matches": {key: list(value) for key, value in matches.items()},
        "_levels": dict(levels or {}),
    }


def _reference_graph_candidates(
    identifiers: list[str], *, country_scope: str = "", reference_system: str | None = None,
    expected_level: str | None = None,
    padding_matches: dict[str, str] | None = None,
    cancelled: Callable[[], bool] | None = None,
) -> list[dict[str, Any]]:
    lookup_to_original: dict[str, list[str]] = defaultdict(list)
    try:
        from .reference_graph import ReferenceRouteUnavailable, identify_aliases
        from .reference_exchange import _normalize_source_loc_id

        # The public ZIP/ZCTA name is normalized to overlay_zcta, while the
        # exact reference graph stores its Census system identifier.
        graph_system = (
            "usa.census.2020.zcta5.geoid"
            if reference_system == "overlay_zcta" else reference_system
        )

        for identifier in identifiers:
            lookup = identifier
            if (reference_system and reference_system != "overlay_zcta") or country_scope == "GBR":
                lookup = _normalize_source_loc_id(reference_system, identifier, country_scope)
            lookup_to_original[lookup].append(identifier)

        from .reference_exchange import native_padding_candidates

        padding = native_padding_candidates(country_scope, identifiers) if padding_matches is not None else {}
        alias_rows = identify_aliases(
            list(dict.fromkeys([*lookup_to_original, *padding.values()])),
            limit=max(100, len(identifiers) * 25),
            iso3=country_scope or None,
            reference_system=graph_system,
            cancelled=lambda: _cancel_point(cancelled),
        )
    except IdentificationCancelled:
        raise
    except ReferenceRouteUnavailable:
        # A stale selected index is a route failure, not evidence that the
        # identifier is absent. Do not turn it into an ordinary no-match.
        raise
    except Exception as exc:
        raise ReferenceRouteUnavailable("selected alias lookup failed") from exc
    grouped: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    if padding and padding_matches is not None:
        verified = {row.get("external_id") for row in alias_rows
                    if row.get("reference_system") == "admin.native_id" and row.get("loc_id")}
        padding_matches.update({v: code for v, code in padding.items() if code in verified})
    for row in alias_rows:
        system = normalize_identifier_system(row.get("reference_system"))
        external_id = str(row.get("external_id") or "")
        loc_id = str(row.get("loc_id") or "")
        if country_scope and not (loc_id == country_scope or loc_id.startswith(country_scope + "-")):
            continue
        if system and external_id and loc_id:
            for original in lookup_to_original.get(external_id, []):
                grouped[system][original].append(loc_id)
    if expected_level and not reference_system:
        if expected_level.startswith("admin_"):
            grouped = {system: matches for system, matches in grouped.items()
                       if system == "admin.native_id" or "admin_" in system or ".admin." in system}
        elif expected_level == "zcta":
            grouped = {system: matches for system, matches in grouped.items()
                       if system in {"overlay_zcta", "usa.census.2020.zcta5.geoid"}}
        else:
            grouped = {}
    identity_levels: dict[str, str] = {
        loc_id: "admin_0"
        for matches in grouped.values()
        for values in matches.values()
        for loc_id in values
        if re.fullmatch(r"[A-Z]{3}", loc_id)
    }
    if reference_system == "overlay_zcta":
        # The exact alias system already defines the geography level. Avoid
        # opening the much larger identity and admin-route partitions merely
        # to rediscover that a verified ZIP alias is a ZCTA.
        identity_levels.update({
            loc_id: "zcta"
            for matches in grouped.values()
            for values in matches.values()
            for loc_id in values
        })
    elif expected_level or "admin.native_id" in grouped:
        try:
            level_matches = grouped.values() if expected_level else [grouped["admin.native_id"]]
            loc_ids = list(dict.fromkeys(
                loc_id for matches in level_matches for values in matches.values() for loc_id in values
                if loc_id not in identity_levels
            ))
            for row in _identity_metadata_for_loc_ids(loc_ids).values():
                loc_id = str(row.get("loc_id") or "")
                raw_level = row.get("admin_level")
                if raw_level is None or str(raw_level).strip() == "":
                    raw_level = row.get("level")
                level = str(raw_level if raw_level is not None else "").strip()
                if loc_id and level:
                    identity_levels[loc_id] = level if level.startswith("admin_") else f"admin_{level}"
        except Exception:
            identity_levels = {}

    results = []
    for system, matches in grouped.items():
        if expected_level:
            matches = {
                external_id: [
                    loc_id for loc_id in loc_ids
                    if identity_levels.get(loc_id) == expected_level
                ]
                for external_id, loc_ids in matches.items()
            }
            matches = {external_id: loc_ids for external_id, loc_ids in matches.items() if loc_ids}
        levels = {}
        for external_id, loc_ids in matches.items():
            found = {identity_levels.get(loc_id) for loc_id in loc_ids if identity_levels.get(loc_id)}
            if len(found) == 1:
                levels[external_id] = found.pop()
        candidate = _candidate(
            system=system,
            identifiers=identifiers,
            matches=dict(matches),
            levels=levels,
            method="reference_graph_exact_alias",
        )
        scopes = sorted({loc_id.split("-", 1)[0] for values in matches.values() for loc_id in values if loc_id})
        candidate["country_scopes"] = scopes
        results.append(candidate)
    return results


def _invalid_identification_contract(*, code: str, message: str, reason: str, question_id: str, prompt: str, maps_to: str) -> dict[str, Any]:
    return {
        "ok": False,
        "status": "invalid_request",
        "error": {"code": code, "message": message},
        "warnings": [{
            "code": "strict_input_contract",
            "message": "Translate natural language into the documented JSON shape before calling this tool; identifier values must remain strings so leading zeros survive.",
        }],
        "guidance": {
            "action": "translate_then_retry",
            "required_shape": {"identifiers": ["06073000100", "06073000201"]},
            "example_call": {
                "tool": "identify_reference_system",
                "arguments": {
                    "identifiers": ["06073000100", "06073000201"],
                    "expected": {"system": "us_census_geoid", "geo_level": "tract", "vintage": "2020"},
                    "country_scope": "USA",
                },
            },
        },
        "clarification": {
            "required": True,
            "reason": reason,
            "questions": [{
                "id": question_id,
                "prompt": prompt,
                "answer_schema": {"type": "array", "minItems": 1, "items": {"type": "string"}} if maps_to == "identifiers" else {"type": "string"},
                "maps_to": maps_to,
            }],
        },
    }


def _dataset_interpretations(
    identifiers: list[str],
    *,
    dataset_context: dict[str, Any],
    candidates: list[dict[str, Any]],
    expected_level: str | None,
) -> list[dict[str, Any]]:
    """Combine cheap dataset clues with exact identifier verification.

    These scores are discovery guidance, not identity assertions. Exact match
    counts remain separate so a friendly confidence label cannot hide partial
    identifier coverage.
    """
    if not dataset_context:
        return []

    column_name = str(dataset_context.get("column_name") or "").strip()
    raw_column_names = dataset_context.get("column_names")
    column_names = [
        str(value).strip()
        for value in (raw_column_names if isinstance(raw_column_names, list) else [])
        if str(value).strip()
    ]
    row_geography = str(dataset_context.get("row_geography") or "").strip().lower()
    from .dataset_column_selection import geography_header

    normalized_column = geography_header(column_name)
    normalized_columns = {geography_header(value) for value in column_names}
    local_format_match_rate = dataset_context.get("local_format_match_rate")
    try:
        local_format_match_rate = max(0.0, min(1.0, float(local_format_match_rate)))
    except (TypeError, ValueError):
        local_format_match_rate = None

    by_system = {str(item.get("system") or ""): item for item in candidates}
    all_five_digits = bool(identifiers) and all(
        value.isdigit() and len(value) == 5 for value in identifiers
    )
    census_county_shape = bool(identifiers) and all(
        census_geoid_level(value.zfill(5)) == "admin_2" for value in identifiers
    )
    has_state_component = bool(normalized_columns & {
        "statefp", "state_fips", "statefips", "stusps", "stateabbr",
    })
    has_county_component = bool(normalized_columns & {
        "countyfp", "county_fips", "countyfips", "county_code", "county_name",
    })
    header_says_zip = bool(re.search(r"(?:^|_)(?:zip|zipcode|zip_code|zcta|postal_code)(?:$|_)", normalized_column))
    header_says_county = "county" in normalized_column
    header_says_geoid = bool(re.search(r"(?:^|_)geoid\d*(?:$|_)", normalized_column))
    hint_says_county = "county" in row_geography
    hint_says_zip = "zip" in row_geography or "zcta" in row_geography

    def verified_evidence(system: str) -> tuple[float, list[str]]:
        candidate = by_system.get(system) or {}
        match_rate = float(candidate.get("match_rate") or 0.0)
        match_count = int(candidate.get("match_count") or 0)
        evidence: list[str] = []
        if match_count:
            evidence.append(f"{match_count}/{len(identifiers)} sampled identifiers matched exactly")
        else:
            evidence.append("format alternative; exact maintained matches were not checked in this call")
        return match_rate, evidence

    interpretations: list[dict[str, Any]] = []
    if all_five_digits or census_county_shape:
        match_rate, evidence = verified_evidence(US_CENSUS_GEOID_SYSTEM)
        score = 0.0
        if census_county_shape:
            score += 0.25
            evidence.append(
                "values have the five-digit state-plus-county GEOID shape" if all_five_digits
                else "values fit the county GEOID format after restoring leading zeros"
            )
        if header_says_county:
            score += 0.25
            evidence.append("the selected column name explicitly says county")
        elif header_says_geoid:
            score += 0.15
            evidence.append("the selected column is named GEOID")
        if has_state_component and has_county_component:
            score += 0.20
            evidence.append("state and county component columns corroborate the combined identifier")
        if hint_says_county:
            score += 0.15
            evidence.append("the caller described the row geography as county")
        score += 0.15 * match_rate
        if expected_level and expected_level != "admin_2":
            score *= 0.35
        interpretations.append({
            "system": US_CENSUS_GEOID_SYSTEM,
            "geo_level": "admin_2",
            "label": "US Census county GEOID",
            "confidence_score": round(min(1.0, score), 3),
            "confidence": "high" if score >= 0.8 else "medium" if score >= 0.5 else "low",
            "verified": bool(match_rate),
            "match_rate": match_rate if match_rate else None,
            "evidence": evidence,
        })

        match_rate, evidence = verified_evidence("overlay_zcta")
        score = 0.20
        evidence.append(
            "five-digit values can also resemble ZIP/ZCTA identifiers" if all_five_digits
            else "ZIP codes can also lose leading zeros"
        )
        if header_says_zip:
            score += 0.35
            evidence.append("the selected column name says ZIP, postal, or ZCTA")
        if hint_says_zip:
            score += 0.20
            evidence.append("the caller described the row geography as ZIP/ZCTA")
        if has_state_component and has_county_component:
            score -= 0.15
            evidence.append("separate state and county fields make the ZIP/ZCTA reading less likely")
        score += 0.25 * match_rate
        score = max(0.0, min(1.0, score))
        interpretations.append({
            "system": "overlay_zcta",
            "geo_level": "zcta",
            "label": "US ZIP Code Tabulation Area (ZCTA)",
            "confidence_score": round(score, 3),
            "confidence": "high" if score >= 0.8 else "medium" if score >= 0.5 else "low",
            "verified": bool(match_rate),
            "match_rate": match_rate if match_rate else None,
            "evidence": evidence,
        })

    for candidate in candidates:
        system = str(candidate.get("system") or "")
        if system == "admin.native_id" and any(
            item["system"] == US_CENSUS_GEOID_SYSTEM and item.get("verified")
            for item in interpretations
        ):
            continue
        if not system or any(item["system"] == system for item in interpretations):
            continue
        match_rate, evidence = verified_evidence(system)
        geo_level = (candidate.get("geo_levels") or [None])[0]
        score = min(1.0, 0.70 * match_rate)
        if local_format_match_rate is not None:
            score = min(1.0, score + 0.05 * local_format_match_rate)
            evidence.append(f"{local_format_match_rate:.0%} of populated values fit the locally detected format")
        if hint_says_county or (has_state_component and has_county_component):
            if geo_level == "admin_2" or "county" in system:
                score = min(1.0, score + 0.15)
            else:
                score *= 0.25
                evidence.append("county row/companion-column context makes this exact-code collision unlikely")
        interpretations.append({
            "system": system,
            "geo_level": geo_level,
            "label": system.replace("_", " "),
            "confidence_score": round(score, 3),
            "confidence": "high" if score >= 0.8 else "medium" if score >= 0.5 else "low",
            "verified": bool(match_rate),
            "match_rate": match_rate,
            "evidence": evidence,
        })

    interpretations.sort(key=lambda item: (-float(item["confidence_score"]), str(item["system"])))
    return interpretations[:3]


def identify_reference_system(
    identifiers: list[Any],
    *,
    expected: dict[str, Any] | None = None,
    country_scope: str | None = None,
    validation_scope: str = "sample",
    dataset_context: dict[str, Any] | None = None,
    cancelled: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Rank maintained reference systems for a bounded identifier set."""
    _cancel_point(cancelled)
    if not isinstance(identifiers, list):
        return _invalid_identification_contract(
            code="invalid_identifiers_type",
            message="identifiers must be an array of strings, not prose or a comma-delimited string",
            reason="identifier_values_malformed",
            question_id="identifier_values",
            prompt="Provide the geography identifiers as a list of strings while preserving leading zeros.",
            maps_to="identifiers",
        )
    if any(not isinstance(value, str) for value in identifiers):
        return _invalid_identification_contract(
            code="identifier_strings_required",
            message="every identifier must be a string so leading zeros are preserved",
            reason="identifier_values_malformed",
            question_id="identifier_values",
            prompt="Provide the geography identifiers as strings, including any leading zeros.",
            maps_to="identifiers",
        )
    if expected is not None and not isinstance(expected, dict):
        return _invalid_identification_contract(
            code="invalid_expected_type",
            message="expected must be an object with optional system, geo_level, vintage, and country_scope fields",
            reason="expected_declaration_malformed",
            question_id="expected_declaration",
            prompt="What system, geography level, vintage, and country does the dataset declare?",
            maps_to="expected",
        )
    if dataset_context is not None and not isinstance(dataset_context, dict):
        return _invalid_identification_contract(
            code="invalid_dataset_context_type",
            message="dataset_context must be an object containing bounded column and row-geography clues",
            reason="dataset_context_malformed",
            question_id="dataset_context",
            prompt="Provide dataset context as an object, or omit it.",
            maps_to="dataset_context",
        )
    if validation_scope not in {"sample", "all_distinct_identifiers"}:
        return _invalid_identification_contract(
            code="invalid_validation_scope",
            message="validation_scope must be 'sample' or 'all_distinct_identifiers'",
            reason="validation_scope_malformed",
            question_id="validation_scope",
            prompt="Are these values a representative sample or every distinct identifier in the dataset?",
            maps_to="validation_scope",
        )
    values = list(dict.fromkeys(str(value).strip() for value in identifiers if str(value).strip()))
    if not values:
        return _invalid_identification_contract(
            code="identifiers_required",
            message="at least one non-empty identifier is required",
            reason="identifier_values_missing",
            question_id="identifier_values",
            prompt="Which column or values contain the geography identifiers? Provide a representative list while preserving leading zeros.",
            maps_to="identifiers",
        )
    expected = expected if isinstance(expected, dict) else {}
    expected_system = normalize_identifier_system(expected.get("system"))
    expected_level = _expected_level(expected.get("geo_level") or expected.get("admin_level"))
    expected_vintage = str(expected.get("vintage") or "").strip() or None
    expected_source_release = str(expected.get("source_release") or "").strip() or None
    expected_internal_release = str(expected.get("internal_release") or "").strip() or None
    country = str(country_scope or expected.get("country_scope") or "").strip().upper()

    from .dataset_column_selection import geography_header, postal_format_only
    if postal_format_only(geography_header((dataset_context or {}).get("column_name")), country):
        return _invalid_identification_contract(
            code="postal_conversion_unavailable",
            message="German PLZ postcodes cannot be converted here. Matching district codes are unrelated.",
            reason="unsupported_postal_system", question_id="alternate_geography",
            prompt="Can you supply coordinates or a municipality name?", maps_to="identifiers")

    listing: dict[str, Any] = {}
    if country:
        from .reference_exchange import list_reference_systems

        listing = list_reference_systems(country_scope=country, lite_scope_only=True)
        if (listing.get("error") or {}).get("code") == "reference_scope_metadata_unavailable":
            return {"ok": False, "status": "route_unavailable", "error": {
                "code": "reference_route_unavailable",
                "message": "Selected reference-system scope metadata is stale.",
            }}

    candidates: list[dict[str, Any]] = []

    census_matches: dict[str, list[str]] = {}
    census_levels: dict[str, str] = {}
    county_normalizations: dict[str, str] = {}
    historical_counties = {}
    if (not country or country == "USA") and (not expected_system or expected_system == US_CENSUS_GEOID_SYSTEM):
        county_codes = {
            value: value.zfill(5) for value in values
            if expected_level in {None, "admin_2"}
            and re.fullmatch(r"[0-9]{4,5}", value)
            and census_geoid_level(value.zfill(5)) == "admin_2"
        }
        county_loc_ids = {value: census_geoid_to_loc_id(code) for value, code in county_codes.items()}
        county_identities = _admin_route_metadata_for_loc_ids(list(county_loc_ids.values()))
        missing_counties = set(county_loc_ids.values()) - set(county_identities)
        if missing_counties and len(county_codes) == len(values):
            from .reference_graph import administrative_events, ReferenceRouteUnavailable
            try:
                events = administrative_events("USA")
            except (OSError, ReferenceRouteUnavailable):
                events = []
            for event in events:
                former = event.get("source_loc_id")
                last = event.get("last_observed")
                if (former in missing_counties and last and event.get("relationship_type") in
                        {"superseded_by", "statistical_crosswalk"}):
                    historical_counties[former] = int(last)
        for value in values:
            level = census_geoid_level(value)
            loc_id = census_geoid_to_loc_id(value)
            if value in county_codes:
                if county_loc_ids[value] not in county_identities:
                    last = historical_counties.get(county_loc_ids[value])
                    if not last or (expected_vintage and str(expected_vintage).removeprefix("census_") != "2020"):
                        continue
                if county_codes[value] != value:
                    county_normalizations[value] = county_codes[value]
                    continue
            if loc_id and (not expected_level or level == expected_level):
                census_matches[value] = [loc_id]
                census_levels[value] = str(level)
        if census_matches:
            candidates.append(_candidate(
                system=US_CENSUS_GEOID_SYSTEM,
                identifiers=values,
                matches=census_matches,
                levels=census_levels,
                method="exact_identifier_crosswalk",
                expected_vintage=expected_vintage or "2020",
                country_scope=country or "USA",
            ))

    if not expected_system or expected_system == "un.m49":
        shaped = [value for value in values if re.fullmatch(r"[0-9]{1,3}", value)
                  and (not country or country == "GLOBAL")]
        try:
            from .global_admin0_query import load_global_admin0_identities
            from .geography_reference import load_un_m49_to_iso3

            mapping = load_un_m49_to_iso3()
            targets = {value: mapping.get(str(int(value))) for value in shaped}
            identity_rows = load_global_admin0_identities([target for target in targets.values() if target]) or {}
        except Exception:
            targets, identity_rows = {}, {}
        matches = {value: [target] for value, target in targets.items() if target in identity_rows}
        if matches:
            candidates.append(_candidate(
                system="un.m49", identifiers=values, matches=matches,
                levels={value: "admin_0" for value in matches},
                method="exact_identifier_crosswalk", country_scope="GLOBAL",
            ))

    geoboundaries_code_checked = False
    if not expected_system or expected_system == "geoboundaries.code":
        shaped = [value for value in values if re.fullmatch(r"[A-Za-z]{3}", value) and
                  (not country or country == "GLOBAL" or value.upper() == country)]
        aliases = {}
        try:
            from .global_admin0_query import load_global_admin0_identities
            from .geography_reference import load_country_code_aliases

            aliases = load_country_code_aliases()
            identity_rows = load_global_admin0_identities([aliases.get(value.upper(), value.upper()) for value in shaped]) or {}
        except Exception:
            identity_rows = {}
        matches = {
            value: [aliases.get(value.upper(), value.upper())]
            for value in shaped
            if aliases.get(value.upper(), value.upper()) in identity_rows
        }
        if matches:
            candidates.append(_candidate(
                system="geoboundaries.code",
                identifiers=values,
                matches=matches,
                levels={value: "admin_0" for value in matches},
                method="exact_identifier_lookup",
                country_scope="",
            ))
        geoboundaries_code_checked = expected_system == "geoboundaries.code"

    if not expected_system or expected_system == "daedalmap.loc_id":
        # The regex is a prefilter, not the evidence. It only decides which
        # values are worth a lookup; matching it never means the identifier
        # exists. Verifying against maintained identities is what keeps a
        # foreign UUID from being reported as a confirmed loc_id at
        # match_rate 1.0, which is how Overture GERS ids read here before.
        shaped = [
            value for value in values
            if re.fullmatch(r"[A-Za-z0-9]+(?:-[A-Za-z0-9]+)+", value)
            and (not country or country in {"GLOBAL", "MARINE"} or value.upper().startswith(f"{country}-"))
        ]
        verified = _verified_loc_ids(shaped)
        loc_matches = {
            value: [value.upper()]
            for value in shaped
            if value.upper() in verified
        }
        if loc_matches:
            candidates.append(_candidate(
                system="daedalmap.loc_id", identifiers=values, matches=loc_matches,
                method="loc_id_passthrough", country_scope=country,
            ))

    for system, prefix in (
        ("overlay_nws_public_zone", "USA-NWSZ-"),
        ("overlay_nws_fire_weather_zone", "USA-NWSFZ-"),
    ):
        if country and country != "USA":
            continue
        if expected_system and expected_system != system:
            continue
        matches = {
            value: [prefix + value.upper()]
            for value in values
            if re.fullmatch(r"[A-Za-z]{2}Z\d{3}", value)
        }
        if matches:
            candidates.append(_candidate(
                system=system, identifiers=values, matches=matches,
                method="exact_identifier_lookup", country_scope=country or "USA",
            ))

    for adapter in admitted_external_adapters():
        _cancel_point(cancelled)
        if expected_system and expected_system != adapter.system:
            continue
        # Identifier shape only bounds the lookup. A maintained
        # equivalence edge is the evidence; containment and overlap edges
        # deliberately cannot produce a recommended loc_id binding.
        shaped = [value for value in values if identifier_matches(adapter, value)]
        try:
            evidence = external_equivalence_matches(
                adapter.system,
                shaped,
                country_scope=country or None,
                source_release=expected_source_release,
                internal_release=expected_internal_release,
            ) if shaped else {"matches": {}}
        except ExternalReferenceUnavailable:
            return {"ok": False, "status": "route_unavailable",
                    "error": {"code": "external_system_unavailable",
                              "message": "The selected external-reference bridge could not be read. No identifier match or absence was established."}}
        matches = evidence.get("matches") or {}
        if matches:
            candidate = _candidate(
                system=adapter.system,
                identifiers=values,
                matches=matches,
                method="typed_external_equivalence",
                country_scope=country,
            )
            candidate["source_releases"] = evidence.get("source_releases") or []
            candidate["internal_releases"] = evidence.get("internal_releases") or []
            candidate["source_levels"] = evidence.get("source_levels") or []
            candidates.append(candidate)

    # An explicitly declared system with complete maintained adapter evidence
    # does not need a second lookup through the reference graph. That graph
    # search exists to discover or corroborate an unknown/partial system; in a
    # hosted cold process it can otherwise hydrate alias partitions across the
    # object store after the answer is already known.
    expected_system_fully_matched = bool(expected_system) and any(
        candidate.get("system") == expected_system
        and candidate.get("match_count") == len(values)
        and candidate.get("method") in {
            "exact_identifier_crosswalk",
            "typed_external_equivalence",
        }
        for candidate in candidates
    )
    suggestions = {}
    if not expected_system_fully_matched and not geoboundaries_code_checked:
        graph_kwargs: dict[str, Any] = {
            "country_scope": country,
            "reference_system": expected_system or None,
            "expected_level": expected_level,
        }
        from .reference_exchange import native_padding_candidates
        if (not expected_system or expected_system == "admin.native_id") and native_padding_candidates(country, values):
            graph_kwargs["padding_matches"] = suggestions
        if cancelled is not None:
            graph_kwargs["cancelled"] = cancelled
        from .reference_graph import ReferenceRouteUnavailable
        try:
            graph_candidates = _reference_graph_candidates(values, **graph_kwargs)
        except ReferenceRouteUnavailable:
            return {
                "ok": False, "status": "route_unavailable",
                "error": {
                    "code": "reference_route_unavailable",
                    "message": "The selected country alias index is unavailable or stale.",
                },
            }
        for candidate in graph_candidates:
            if not expected_system or candidate["system"] == expected_system:
                candidates.append(candidate)

    # Merge duplicate systems per identifier. A format adapter can recognize
    # every value syntactically while an admitted graph alias corrects only the
    # release-specific values whose generated loc_ids do not exist (notably
    # Connecticut's 2022 tract GEOIDs). Choosing one whole candidate would
    # discard that exact alias evidence.
    by_system: dict[str, dict[str, Any]] = {}
    for candidate in candidates:
        prior = by_system.get(candidate["system"])
        if prior is None:
            by_system[candidate["system"]] = candidate
            continue
        prior_matches = prior.get("_matches") or {}
        incoming_matches = candidate.get("_matches") or {}
        combined: dict[str, list[str]] = {}
        for value in values:
            old = list(prior_matches.get(value) or [])
            new = list(incoming_matches.get(value) or [])
            if not old:
                combined[value] = new
            elif not new:
                combined[value] = old
            elif _METHOD_RANK.get(str(candidate.get("method") or ""), 99) < _METHOD_RANK.get(
                str(prior.get("method") or ""), 99
            ):
                combined[value] = new
            else:
                combined[value] = old
        levels = {**(prior.get("_levels") or {}), **(candidate.get("_levels") or {})}
        by_system[candidate["system"]] = _candidate(
            system=candidate["system"],
            identifiers=values,
            matches=combined,
            levels=levels,
            method=(
                "exact_identifier_crosswalk"
                if candidate["system"] == US_CENSUS_GEOID_SYSTEM
                else str(prior.get("method") or candidate.get("method") or "reference_graph_exact_alias")
            ),
            expected_vintage=expected_vintage,
            country_scope=country,
        )
    candidates = list(by_system.values())
    # Every identifier path, including typed external adapters, should expose
    # the level/country carried by the canonical identities it resolved. This
    # keeps dataset identification generic instead of teaching each caller the
    # semantics of every published country system.
    try:
        resolved_loc_ids = list(dict.fromkeys(
            loc_id
            for candidate in candidates
            if not candidate.get("geo_levels")
            and candidate.get("method") != "reference_graph_exact_alias"
            for loc_ids in (candidate.get("_matches") or {}).values()
            for loc_id in loc_ids
        ))
        identity_rows = _identity_metadata_for_loc_ids(resolved_loc_ids) if resolved_loc_ids else {}
        for candidate in candidates:
            candidate_loc_ids = [
                loc_id for loc_ids in (candidate.get("_matches") or {}).values() for loc_id in loc_ids
            ]
            levels = set()
            for loc_id in candidate_loc_ids:
                row = identity_rows.get(loc_id) or {}
                raw_level = row.get("admin_level")
                if raw_level is None or str(raw_level).strip() == "":
                    raw_level = row.get("level")
                if raw_level is not None and str(raw_level).strip() != "":
                    text_level = str(raw_level).strip()
                    levels.add(text_level if text_level.startswith("admin_") else f"admin_{text_level}")
            if not candidate.get("geo_levels") and levels:
                candidate["geo_levels"] = sorted(levels)
            if not candidate.get("country_scopes"):
                candidate["country_scopes"] = sorted({loc_id.split("-", 1)[0] for loc_id in candidate_loc_ids if loc_id})
    except Exception:
        pass
    if country == "CAN":
        for candidate in candidates:
            if candidate.get("geo_levels"):
                continue
            system = str(candidate.get("system") or "")
            if ".csduid" in system or ".admin_3." in system:
                candidate["geo_levels"] = ["admin_3"]
            elif "census_consolidated_subdivision" in system:
                candidate["geo_levels"] = ["census_consolidated_subdivision"]
    candidates.sort(key=lambda item: (
        -float(item.get("match_rate") or 0),
        int(item.get("ambiguous_identifier_count") or 0),
        str(item.get("system") or ""),
    ))

    # Only a vintage explicitly declared by the caller may disqualify an
    # otherwise exact identifier-system match. A five-digit county/ZCTA value
    # must not appear unambiguous and silently select the other system merely
    # because one maintained release is temporarily unavailable.
    vintage_is_constrained = expected_vintage is not None
    full_matches = [
        candidate for candidate in candidates
        if candidate.get("match_rate") == 1.0
        and (
            not vintage_is_constrained
            or candidate.get("expected_vintage_supported") is not False
        )
    ]
    # Collapse concurring systems before deciding ambiguity. Systems that name
    # the same referent are not competing readings of the identifier, and
    # reporting them as a conflict blocks the binding on a question whose every
    # answer resolves identically.
    concurring_systems: list[str] = []
    if len(full_matches) > 1 and _candidates_resolve_alike(full_matches):
        concurring_systems = sorted(str(item.get("system") or "") for item in full_matches)
        # Bind the system carrying the most evidence, not the alphabetically
        # first one. A census GEOID adapter knows the level and vintage; a bare
        # reference-graph native id knows neither, and both naming USA-NY-061
        # does not make them equally good bindings.
        full_matches = sorted(full_matches, key=lambda item: _METHOD_RANK.get(
            str(item.get("method") or ""), len(_METHOD_RANK)
        ))[:1]

    if not candidates:
        status = "unmatched"
    elif expected_system:
        status = "matched" if candidates[0] in full_matches else "partial_match"
    elif len(full_matches) == 1:
        status = "matched"
    elif len(full_matches) > 1:
        status = "ambiguous"
    else:
        status = "partial_match"

    public_candidates = [
        {key: value for key, value in candidate.items() if not key.startswith("_")}
        for candidate in candidates
    ]
    # Source-detail suffixes are graph storage identities, never public IDs.
    for candidate in public_candidates:
        for match in candidate.get("sample_matches") or []:
            match["loc_ids"] = list(dict.fromkeys(
                str(loc_id).split("::source_detail", 1)[0]
                for loc_id in match.get("loc_ids") or []
            ))
    canada_census_groups = []
    if country == "CAN" and not expected_system and status == "ambiguous":
        grouped_census: dict[str, list[dict[str, Any]]] = {"census_subdivision": [], "census_consolidated_subdivision": []}
        for candidate in public_candidates:
            system = str(candidate.get("system") or "")
            if "consolidated_subdivision" in system:
                group = "census_consolidated_subdivision"
                candidate["geo_levels"] = ["census_consolidated_subdivision"]
            elif ".csduid" in system or ".admin_3." in system:
                group = "census_subdivision"
                candidate["geo_levels"] = ["admin_3"]
            else:
                continue
            candidate["geography_type"] = group
            grouped_census[group].append(candidate)
        if sum(len(rows) for rows in grouped_census.values()) >= 5:
            for group, rows in grouped_census.items():
                if not rows:
                    continue
                # The source-detail alias and the admitted Statistics Canada
                # code describe the same 2021 CCS geography. Prefer the public
                # source system and one latest-vintage representative per type.
                canonical = [row for row in rows if "source_detail" not in str(row["system"])]
                canonical_years = {
                    year for row in canonical
                    for year in re.findall(r"(?:19|20)\d{2}", str(row["system"]))
                }
                systems = canonical + [
                    row for row in rows
                    if "source_detail" in str(row["system"])
                    and not canonical_years.intersection(
                        re.findall(r"(?:19|20)\d{2}", str(row["system"])))
                ]
                latest = max(systems, key=lambda row: (
                    max([int(year) for year in re.findall(r"(?:19|20)\d{2}", row["system"])] or [0]),
                    str(row["system"]),
                ))
                canada_census_groups.append({
                    "geography_type": group,
                    "label": "Census subdivision (CSDUID)" if group == "census_subdivision" else "Census consolidated subdivision (CCS)",
                    "system": latest["system"],
                    "matched_identifiers": max(row.get("match_count") or 0 for row in rows),
                    "geo_levels": rows[0]["geo_levels"],
                    "source_vintages": sorted({year for row in systems for year in re.findall(r"(?:19|20)\d{2}", row["system"])}),
                })
    if public_candidates:
        if listing.get("ok"):
            examples_by_system: dict[str, list[str]] = {}
            for system in listing.get("systems") or []:
                examples = examples_by_system.setdefault(str(system.get("system") or ""), [])
                for value in system.get("examples") or []:
                    if value not in examples and len(examples) < 10:
                        examples.append(value)
            for candidate in public_candidates:
                examples = examples_by_system.get(str(candidate.get("system") or "")) or []
                if examples:
                    candidate["identifier_examples"] = examples
                    shapes = {_identifier_shape(example) for example in examples}
                    candidate["example_format_match_rate"] = round(
                        sum(_identifier_shape(value) in shapes for value in values) / len(values), 6
                    )
    usa_groups = (
        _usa_candidate_groups([candidate for candidate in public_candidates
                               if candidate.get("match_rate") == 1.0])
        if country == "USA" and not expected_system and status == "ambiguous"
        else []
    )
    dataset_interpretations = _dataset_interpretations(
        values,
        dataset_context=dataset_context or {},
        candidates=public_candidates,
        expected_level=expected_level,
    )
    selected = full_matches[0] if full_matches and status == "matched" else None
    if (
        selected is None
        and expected_system
        and candidates
        and candidates[0].get("match_count")
        and candidates[0].get("expected_vintage_supported") is not False
    ):
        # An explicit system confirmation can bind the rows that do match while
        # preserving partial_match and per-row failures for the rest. This is
        # the normal bulk-join contract: useful rows are not discarded because
        # a few identifiers need later review. An explicitly unavailable
        # vintage remains unbound because retrying with supported source
        # context is required before conversion.
        selected = candidates[0]
    mixed_binding_reason = ""
    if selected and selected.get("system") == "admin.native_id":
        selected_levels = selected.get("geo_levels") or []
        selected_scopes = selected.get("country_scopes") or []
        if len(selected_scopes) != 1:
            mixed_binding_reason = "more than one country scope"
        elif len(selected_levels) > 1:
            mixed_binding_reason = "more than one administrative level"
        if mixed_binding_reason:
            selected = None
            status = "mixed_geography"
    recommended_binding = None
    if selected:
        levels = selected.get("geo_levels") or []
        selected_scopes = selected.get("country_scopes") or []
        recommended_binding = {
            "mode": "reference",
            "system": selected["system"],
            "geo_level": levels[0] if len(levels) == 1 else expected_level,
            "vintage": expected_vintage or (
                "2020" if selected["system"] == US_CENSUS_GEOID_SYSTEM else None
            ),
            "country_scope": country or (
                "USA" if selected["system"] == US_CENSUS_GEOID_SYSTEM
                else selected_scopes[0] if len(selected_scopes) == 1 else None
            ),
        }
        if any(selected["system"] == adapter.system for adapter in admitted_external_adapters()):
            source_releases = selected.get("source_releases") or []
            internal_releases = selected.get("internal_releases") or []
            recommended_binding["source_release"] = expected_source_release or (
                source_releases[0] if len(source_releases) == 1 else None
            )
            recommended_binding["internal_release"] = expected_internal_release or (
                internal_releases[0] if len(internal_releases) == 1 else None
            )
    warnings: list[dict[str, Any]] = []
    guidance = None
    clarification = None
    if str(validation_scope or "sample") == "sample" and status in {"matched", "ambiguous", "partial_match"}:
        warnings.append({
            "code": "sample_validation_only",
            "message": (
                "Only the supplied sample was checked to identify the reference system. "
                "When next_call is supplied, use convert_reference for bounded conversions in the selected country scope. "
                "Conversion validates each submitted identifier and reports unmatched keys; "
                "it does not validate rows that were not submitted. Consult get_tool_help "
                "for the active batch limit. Large conversion jobs are not exposed."
            ),
        })
    if status == "mixed_geography":
        warnings.append({
            "code": "mixed_dataset_geography",
            "message": (
                f"The supplied native identifiers contain {mixed_binding_reason}. "
                "No file-wide binding was selected because a default country or level would only convert part of the data."
            ),
        })
        guidance = {
            "action": "split_or_use_advanced_converter",
            "message": "Split the file into separate tool calls, or use the advanced data converter (coming soon).",
        }
        clarification = {
            "required": True,
            "reason": "mixed_dataset_geography",
            "questions": [{
                "id": "row_geography_scope",
                "prompt": "Which country and administrative level applies to each group of identifiers?",
                "answer_schema": {"type": "string"},
                "maps_to": None,
            }],
        }
    elif status == "ambiguous":
        choices = [
            {
                "value": candidate.get("system"),
                "label": str(candidate.get("system") or "").replace("_", " "),
                "geo_levels": candidate.get("geo_levels") or [],
                "match_rate": candidate.get("match_rate"),
            }
            for candidate in full_matches
        ]
        if usa_groups:
            choices = [
                {"value": group["system"], "label": group["label"],
                 "geography_type": group["geography_type"],
                 "geo_levels": group["geo_levels"],
                 "source_vintages": group["source_vintages"],
                 "match_rate": group["match_rate"]}
                for group in usa_groups
            ]
        warnings.append({"code": "ambiguous_identifier_system", "message": "More than one maintained reference system matches every supplied identifier; no binding was selected."})
        guidance = {"action": "ask_user_then_retry", "message": "Ask which candidate system the dataset uses, then retry with expected.system (and level/vintage when known)."}
        clarification = {
            "required": True,
            "reason": "ambiguous_reference_system",
            "questions": [{
                "id": "reference_system",
                "prompt": "Which geography identifier system does this dataset use?",
                "answer_schema": {"type": "string", "enum": [choice["value"] for choice in choices]},
                "choices": choices,
                "maps_to": "expected.system",
            }],
            "retry": {
                "tool": "identify_reference_system",
                "base_arguments": {"identifiers": values, "country_scope": country or None, "validation_scope": validation_scope},
                "answer_mapping": {"reference_system": "expected.system"},
            },
        }
    elif status == "partial_match":
        vintage_conflict = any(candidate.get("expected_vintage_supported") is False for candidate in candidates)
        code = "expected_vintage_unavailable" if vintage_conflict else "partial_identifier_match"
        message = (
            "The identifiers match the declared system and level, but the requested vintage is not supported by this identifier adapter."
            if vintage_conflict else
            "Only part of the supplied identifier set matched the declared or detected system."
        )
        warnings.append({"code": code, "message": message})
        field = "vintage" if vintage_conflict else "reference_system"
        clarification = {
            "required": True,
            "reason": code,
            "questions": [{
                "id": field,
                "prompt": "What source vintage does the dataset use?" if vintage_conflict else "Which sampled identifiers failed to match, and what source, geography level, and vintage do those rows use? Remove unrelated values or confirm one exact system before retrying.",
                "answer_schema": {"type": "string"},
                "maps_to": "expected.vintage" if vintage_conflict else None,
            }],
        }
        guidance = {"action": "ask_user_then_retry", "message": message,
                    "recommended_tool": "identify_reference_system"}
    elif status == "unmatched":
        known_systems = {normalize_identifier_system(item.get("system"))
                         for item in listing.get("systems") or []}
        known_systems.update(_SYSTEM_ALIASES.values())
        unknown_system = bool(expected_system and expected_system not in known_systems
                              and get_external_adapter(expected_system) is None)
        code = "unknown_expected_system" if unknown_system else "no_reference_system_match"
        warnings.append({
            "code": code,
            "message": "The expected.system value is not a supported canonical name or alias." if unknown_system else "No maintained exact identifier system matched the supplied values.",
        })
        guidance = {
            "action": "ask_user_then_retry",
            "message": (
                "Ask for the identifier source, geography level, and vintage before retrying. "
                "If expected.system was supplied, check its spelling against the candidate system names."
            ),
        }
        if listing.get("ok"):
            country_systems = sorted({
                str(item.get("system")) for item in listing.get("systems") or []
                if item.get("system")
            })
            guidance["country_systems"] = country_systems[:20]
            guidance["country_system_count"] = len(country_systems)
        clarification = {
            "required": True,
            "reason": code,
            "questions": [{
                "id": "reference_system_description",
                "prompt": "What organization, identifier system, geography level, and vintage produced these values?",
                "answer_schema": {"type": "string"},
                "maps_to": None,
            }],
        }

    if (status == "ambiguous" and census_matches and len(census_matches) == len(values)
            and all(census_levels.get(v) == "admin_2" for v in values)):
        guidance = {
            "action": "ask_user_then_retry",
            "message": "All supplied codes match US counties, but other systems also match. "
                       "If the column contains county FIPS, use the county interpretation below. "
                       "Confirm the column type before converting.",
            "retry": {"tool": "identify_reference_system", "arguments": {
                "identifiers": values, "country_scope": "USA", "validation_scope": validation_scope,
                "expected": {"system": US_CENSUS_GEOID_SYSTEM, "geo_level": "admin_2",
                             **({"vintage": expected_vintage} if expected_vintage else {})},
            }},
        }

    if historical_counties:
        warnings.append({"code": "historical_county_identifiers",
                         "message": "Former county codes occur in the selected administrative history. "
                                    "Confirm the source year before joining. Successor areas may overlap.",
                         "last_observed": historical_counties})
        if recommended_binding and recommended_binding.get("system") == US_CENSUS_GEOID_SYSTEM:
            recommended_binding = None
            selected = None
            guidance = {"action": "confirm_vintage", "message": "Check the original county edition before conversion."}
    if county_normalizations:
        examples = ", ".join(f"{original} -> {normalized}"
                             for original, normalized in list(county_normalizations.items())[:5])
        warnings.append({
            "code": "possible_county_fips_leading_zero_loss",
            "message": (
                f"These values match maintained US county GEOIDs after restoring a leading zero ({examples}). "
                "Confirm that the source uses county FIPS before applying the correction."
            ),
            "suggested_identifiers": county_normalizations,
        })
        if status in {"unmatched", "partial_match"}:
            guidance = {
                "action": "ask_user_then_retry",
                "message": "If the source confirms US county FIPS, retry with the suggested five-digit identifiers.",
                "retry": {
                    "tool": "identify_reference_system",
                    "arguments": {
                        "identifiers": [county_normalizations.get(value, value) for value in values],
                        "country_scope": "USA",
                        "expected": {
                            "system": US_CENSUS_GEOID_SYSTEM,
                            "geo_level": "admin_2",
                            **({"vintage": expected_vintage} if expected_vintage else {}),
                        },
                        "validation_scope": validation_scope,
                    },
                },
            }

    if canada_census_groups:
        choices = [{"value": row["system"], "label": row["label"],
                    "geography_type": row["geography_type"], "geo_levels": row["geo_levels"],
                    "default_vintage": max(row["source_vintages"])}
                   for row in canada_census_groups]
        clarification = {
            "required": True,
            "reason": "canadian_census_geography_ambiguous",
            "questions": [{
                "id": "geography_type",
                "prompt": "Are these Canadian census subdivision (CSDUID) or census consolidated subdivision (CCS) codes? If no source vintage is known, the latest admitted vintage is offered for each type.",
                "answer_schema": {"type": "string", "enum": [choice["value"] for choice in choices]},
                "choices": choices,
                "maps_to": "expected.system",
            }],
            "retry": {"tool": "identify_reference_system", "base_arguments": {
                "identifiers": values, "country_scope": country,
            }, "answer_maps_to": "expected.system",
               "instruction": "Choose CSD or CCS once; pass its choice value as expected.system. The choice uses the latest admitted source vintage unless the dataset documents an older one."},
        }
        guidance = {"action": "ask_user_then_retry", "message": "Choose CSD or CCS once; the offered system defaults to its latest admitted source vintage. Supply the dataset's actual vintage when known."}

    next_call = None
    if suggestions and (not selected or selected.get("system") == "admin.native_id"):
        status, recommended_binding, next_call, guidance = "ambiguous", None, None, None
        warnings.append({"code": "possible_native_leading_zero_loss",
                         "suggested_identifiers": suggestions,
                         "message": "A leading zero gives a maintained native code. Confirm the original width."})
        clarification = {"required": True, "reason": "confirm_identifier_width",
                         "questions": [{"id": "width", "maps_to": "identifiers",
                                        "prompt": "Which exact codes appear in the original source?"}]}

    if recommended_binding and recommended_binding.get("country_scope") and values:
        from .reference_exchange import reference_source_admission_error

        admission_error = reference_source_admission_error(
            recommended_binding["system"], recommended_binding["country_scope"],
        )
        if admission_error:
            warnings.append({
                "code": "conversion_unavailable",
                "message": "The reference system was identified, but conversion is not admitted in the selected catalog.",
            })
            guidance = {
                "action": "conversion_unavailable",
                "message": "Keep the verified identification. No conversion call is recommended until this source system has an admitted execution route.",
                "reason": admission_error["code"],
            }
        else:
            next_call = {
                "tool": "convert_reference",
                "arguments": {
                    "iso3": recommended_binding["country_scope"],
                    "from_system": recommended_binding["system"],
                    "value": (selected.get("sample_matches") or [{"identifier": values[0]}])[0]["identifier"],
                },
            }

    return {
        "ok": status in {"matched", "ambiguous", "partial_match", "mixed_geography"},
        "status": status,
        "validation_scope": str(validation_scope or "sample"),
        "identifier_count": len(identifiers),
        "distinct_identifier_count": len(values),
        "expected": {
            "system": expected_system or None,
            "geo_level": expected_level,
            "vintage": expected_vintage,
            "source_release": expected_source_release,
            "internal_release": expected_internal_release,
            "country_scope": country or None,
        },
        "candidates": [] if canada_census_groups or usa_groups else public_candidates,
        **({"candidate_groups": canada_census_groups or usa_groups,
            "grouped_candidate_count": (
                sum(len(group["systems"]) for group in usa_groups)
                if usa_groups else len(public_candidates)
            )} if canada_census_groups or usa_groups else {}),
        "dataset_context": dataset_context or None,
        "dataset_interpretations": [] if canada_census_groups else dataset_interpretations,
        "concurring_systems": concurring_systems,
        "recommended_binding": recommended_binding,
        "next_call": next_call,
        "needed_context": ["system", "geo_level", "vintage"] if status == "ambiguous" else [],
        "warnings": warnings,
        # The output schema types these as objects; omit them when there is
        # nothing to say instead of emitting null.
        **({"guidance": guidance} if guidance is not None else {}),
        **({"clarification": clarification} if clarification is not None else {}),
    }


def identify_dataset_geography(columns: list[dict[str, Any]], *, dataset_context: dict[str, Any] | None = None,
                               country_scope: str | None = None, cancelled: Callable[[], bool] | None = None) -> dict[str, Any]:
    from .dataset_column_selection import identify_dataset_geography as select_columns
    _cancel_point(cancelled)
    return select_columns(columns, dataset_context=dataset_context, country_scope=country_scope, cancelled=cancelled)
