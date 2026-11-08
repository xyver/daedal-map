"""Maintained historical country identities and temporal name assertions."""

from __future__ import annotations

from datetime import date
from typing import Any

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


