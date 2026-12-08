"""Project public source credits from admitted editions already selected by geography tools."""
from __future__ import annotations

from collections import defaultdict
from functools import lru_cache
import re

from contracts.material_policy import public_source_license
from .geometry_catalog import _catalog_cache_epoch, load_geometry_catalog


@lru_cache(maxsize=2)
def _catalog_sources(epoch):
    catalog = load_geometry_catalog()
    banks = {row["bank_id"]: row for row in catalog.get("geometry_banks") or [] if row.get("bank_id")}
    by_edition = {}
    by_family = defaultdict(set)
    admin = defaultdict(set)
    default_admin = {}
    credits = {}
    for row in catalog.get("family_edition_index") or []:
        scope, family, edition = (row.get(key) for key in ("scope_id", "family_id", "source_release_id"))
        if not scope or not family or row.get("publication_status") not in {"approved_for_publication", "published"}:
            continue
        refs = [public_source_license(value) for value in row.get("source_licenses") or []]
        refs = [value for value in refs if value]
        if refs and isinstance(edition, str) and re.fullmatch(r"[A-Za-z0-9_.-]+", edition):
            selected = []
            for ref in refs:
                credit = {
                    "edition": edition, "source_year": row.get("edition_year"),
                    "source_system": ref.get("source_system") or row.get("authority"),
                    "title": ref.get("source_product") or row.get("source_product"),
                    "url": ref.get("source_url") or row.get("source_reference_url"),
                    "license": ref.get("license"), "attribution": ref.get("attribution"),
                }
                key = tuple(credit.values())
                credits[key] = {k: v for k, v in credit.items() if v}
                selected.append(key)
            by_edition[scope, edition] = tuple(selected)
            by_family[scope, family].update(selected)
        elif scope == "USA" and family == "administrative":
            rights = (banks.get(row.get("bank_id")) or {}).get("source_rights") or {}
            if not rights.get("attribution") or not rights.get("basis") or not row.get("source_reference_url"):
                continue
            credit = {
                "source_system": row.get("authority"), "title": row.get("source_product"),
                "url": row["source_reference_url"], "source_year": row.get("edition_year"),
                "license": rights["basis"].partition(";")[0], "attribution": rights["attribution"],
            }
            key = tuple(credit.values())
            credits[key] = {k: v for k, v in credit.items() if v}
            admin[scope, row.get("admin_level"), row.get("edition_year")].add(key)
            general = {k: v for k, v in credit.items() if k not in {"url", "source_year"} and v}
            default_admin[scope] = tuple(general.values())
            credits[default_admin[scope]] = general
    return by_edition, by_family, admin, default_admin, credits


def geography_source_citations(payload: dict) -> list[dict]:
    by_edition, by_family, admin, default_admin, credits = _catalog_sources(_catalog_cache_epoch())
    selected = set()
    pending = [(payload, None, None, False)]
    while pending:
        node, scope, family, global_route = pending.pop()
        if isinstance(node, list):
            pending.extend((item, scope, family, global_route) for item in node)
            continue
        if not isinstance(node, dict) or node.get("error"):
            continue
        parent_scope = scope
        loc_id = node.get("loc_id") or node.get("resolved_loc_id") or node.get("value")
        if isinstance(loc_id, str) and re.fullmatch(r"[A-Z]{3}(?:-[A-Z0-9{}-]+)?", loc_id):
            scope = loc_id.split("-", 1)[0]
        elif isinstance(node.get("scope_id"), str):
            scope = node["scope_id"]
        own_family = node.get("geography_family") or node.get("family") or node.get("resolved_family")
        family = own_family if isinstance(own_family, str) else family
        global_route = global_route or str(node.get("query_layout") or "").startswith("global")
        vintage = node.get("relationship_vintage")
        source, target = node.get("source_edition"), node.get("target_edition")
        if isinstance(vintage, str) and vintage.count("@") == 1 and not (source or target):
            source, target = vintage.split("@")
        outgoing = node.get("direction") == "outgoing"
        related_scopes = (parent_scope or scope, scope) if outgoing else (scope, parent_scope or scope)
        fields = [(related_scopes[0], source), (related_scopes[1], target),
                  (scope, node.get("source_vintage"))]
        exact = {key for own_scope, value in fields if isinstance(value, str)
                 for key in by_edition.get((own_scope, value), ())}
        selected.update(exact)
        if not exact and isinstance(loc_id, str):
            edition = node.get("source_edition")
            year = node.get("source_year") or (edition.get("source_year") if isinstance(edition, dict) else None)
            match = re.fullmatch(r"(?:census_)?((?:19|20)\d{2})", str(year or node.get("source_vintage") or ""))
            if (node.get("admin_level") is not None or family == "administrative"
                    or str(family or "").startswith("admin_")) and not global_route:
                level = str(node.get("admin_level") if node.get("admin_level") is not None else family)
                level = level.removeprefix("admin_")
                dated = admin.get((scope, int(level), int(match[1])), set()) if match and level.isdigit() else set()
                if len(dated) == 1:
                    selected.update(dated)
                elif not match and scope in default_admin:
                    selected.add(default_admin[scope])
            elif own_family and not any(value for _, value in fields) and (known := by_family.get((scope, family))) and len(known) == 1:
                selected.update(known)
        pending.extend((value, scope, family, global_route) for key, value in node.items()
                       if key not in {"provenance", "source_edition", "geometry", "coordinates"}
                       and isinstance(value, (dict, list)))
    rows = [credits[key] for key in selected]
    dated = {(row.get("source_system"), row.get("title"), row.get("license")) for row in rows
             if row.get("source_year") or row.get("edition")}
    return sorted((row for row in rows if row.get("source_year") or row.get("edition") or
                   (row.get("source_system"), row.get("title"), row.get("license")) not in dated), key=lambda row: (
        row.get("source_system") or "", row.get("title") or "", str(row.get("source_year") or row.get("edition") or ""),
        row.get("license") or "",
    ))
