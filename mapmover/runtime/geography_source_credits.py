"""Project public source credits from admitted editions already selected by geography tools."""
from __future__ import annotations

from collections import defaultdict
from functools import lru_cache
import re

from contracts.material_policy import public_source_license
from .geometry_catalog import _catalog_cache_epoch, load_geometry_catalog


def _present_credit(credit: dict) -> dict:
    title = str(credit.get("title") or "")
    url = credit.get("url")
    title = title.replace("province_territory Boundary File", "Boundary File for Provinces and Territories")
    title = re.sub(r"\b[a-z]+(?:_[a-z]+)+(?= Boundary File\b)",
                   lambda m: m[0].replace("_", " ").title(), title)
    credit = {**credit, "title": title}
    year = credit.get("source_year")
    attribution = credit.get("attribution")
    if isinstance(attribution, str) and title:
        product = f"{title}, {year} source edition" if year and str(year) not in title else title
        credit["attribution"] = attribution.replace("name of product, reference date", product).replace(
            "product and reference date", product,
        )
    if isinstance(url, str) and url.startswith("https://"):
        credit["citation_url"] = credit.get("citation_url") or url
        if url.split("?", 1)[0].lower().endswith(".pdf"):
            credit["citation_resource"] = "reference_document"
    return credit


def _is_global_route(node: dict) -> bool:
    """Recognize the selected Global reader without inferring it from an ID.

    Global identities retain their country prefix, so a ``CAN-G...`` loc_id
    alone is not sufficient provenance.  The reader/graph route is the
    declared scope signal.  Keep the legacy Admin0-2 layout names explicit
    while also accepting the current Admin0 fallback and graph fallback.
    """
    layout = str(node.get("query_layout") or "")
    return (
        layout in {"global_admin0_2_baseline", "global_admin0_2_point", "global_admin0_point",
                   "global_admin0_catalog"}
        or str(node.get("reference_route") or "") == "global_fallback"
        or str(node.get("graph_scope") or "") == "global"
    )


def _admin_policy_credit(bank: dict, scope: str) -> dict:
    """Use only a resolved, unambiguous license on the selected Admin bank."""
    policy = bank.get("material_policy") or {}
    licenses = policy.get("licenses") or []
    if (bank.get("scope") != scope or bank.get("family_id") != "administrative"
            or len(licenses) != 1 or policy.get("resolution_status") != "resolved"):
        return {}
    license_name = licenses[0]
    urls = {item["source_url"] for item in policy.get("license_evidence") or []
            if item.get("license") == license_name and item.get("source_url")}
    return {"license": license_name, "license_url": next(iter(urls)) if len(urls) == 1 else None,
            "attribution": (policy.get("attribution") or {}).get("text")}


@lru_cache(maxsize=2)
def _catalog_sources(epoch):
    catalog = load_geometry_catalog()
    banks = {row["bank_id"]: row for row in catalog.get("geometry_banks") or [] if row.get("bank_id")}
    by_edition = defaultdict(set)
    by_family = defaultdict(set)
    by_bank = defaultdict(set)
    admin = defaultdict(set)
    default_admin = defaultdict(set)
    credits = {}
    editions = list(catalog.get("family_edition_index") or [])
    edition_banks = {row.get("bank_id") for row in editions}
    editions.extend({
        **bank, "scope_id": bank.get("scope"), "edition_year": bank.get("source_year"),
        "publication_status": "published",
    } for bank in banks.values() if bank.get("bank_id") not in edition_banks
        and bank.get("bank_role") == "selected_temporal_detail"
        and (bank.get("material_policy") or {}).get("hosted_access", {}).get("publication_ready"))
    for row in editions:
        scope, family, edition = (row.get(key) for key in ("scope_id", "family_id", "source_release_id"))
        if not scope or not family or row.get("publication_status") not in {"approved_for_publication", "published"}:
            continue
        bank = banks.get(row.get("bank_id")) or {}
        refs = [public_source_license(value) for value in row.get("source_licenses") or bank.get("source_licenses") or []]
        refs = [value for value in refs if value]
        if family == "administrative":
            rights = bank.get("source_rights") or {}
            level = row.get("admin_level")
            level = bank.get("admin_level") if level is None else level
            year = row.get("edition_year")
            if year is not None and not row.get("source_licenses"):
                # A serving bank can hold several source editions. Use its
                # year-specific credits only for the edition this row selects.
                refs = [ref for ref in refs if not re.fullmatch(r"\d{4}", str(ref.get("source_vintage") or ""))
                        or str(ref.get("source_vintage")) == str(year)]
            for ref in refs or [_admin_policy_credit(bank, scope)]:
                credit = {
                    "source_system": ref.get("source_system") or row.get("authority"),
                    "title": row.get("source_product") or bank.get("source_product") or ref.get("source_product"),
                    "url": row.get("source_reference_url") or bank.get("source_reference_url") or ref.get("source_url"),
                    "source_year": year,
                    "license": ref.get("license") or str(rights.get("basis") or "").partition(";")[0],
                    "license_url": ref.get("license_url"),
                    "citation_url": ref.get("citation_url"),
                    "terms_url": ref.get("terms_url"),
                    "attribution": ref.get("attribution") or rights.get("attribution") or bank.get("attribution_text"),
                }
                if not credit["source_system"] or not credit["title"]:
                    continue
                key = tuple(credit.values())
                credits[key] = {k: v for k, v in credit.items() if v}
                if level is not None:
                    admin[scope, int(level), year].add(key)
                    admin[scope, int(level), None].add(key)
                    for label in {edition, bank.get("source_release_id")}:
                        if isinstance(label, str) and label:
                            admin[scope, int(level), label].add(key)
                if rights.get("attribution"):
                    general = {k: credit[k] for k in ("source_system", "title", "license") if credit[k]}
                    general["attribution"] = rights["attribution"]
                    general_key = tuple(general.values())
                    credits[general_key] = general
                    default_admin[scope].add(general_key)
        elif refs and isinstance(edition, str) and re.fullmatch(r"[A-Za-z0-9_.-]+", edition):
            selected = []
            for ref in refs:
                credit = {
                    "edition": edition, "source_year": row.get("edition_year"),
                    "source_system": ref.get("source_system") or row.get("authority"),
                    "title": ref.get("source_product") or row.get("source_product"),
                    "url": ref.get("citation_url") or ref.get("source_url") or row.get("source_reference_url"),
                    "license": ref.get("license"), "license_url": ref.get("license_url"),
                    "citation_url": ref.get("citation_url"), "terms_url": ref.get("terms_url"),
                    "attribution": ref.get("attribution"),
                }
                key = tuple(credit.values())
                credits[key] = {k: v for k, v in credit.items() if v}
                selected.append(key)
            by_edition[scope, edition].update(selected)
            by_family[scope, family].update(selected)
            if row.get("bank_id"):
                for key in selected:
                    bank_credit = {**credits[key], "bank_id": row["bank_id"],
                                   "citation_scope": "selected_geometry_bank"}
                    source_editions = bank.get("source_editions") or []
                    if bank.get("electoral_authority_scope") and len(source_editions) == 1:
                        bank_credit["edition"] = source_editions[0]
                    bank_key = tuple(bank_credit.values())
                    credits[bank_key] = bank_credit
                    by_bank[row["bank_id"]].add(bank_key)
    return by_edition, by_family, by_bank, admin, default_admin, credits


def geography_source_citations(payload: dict) -> list[dict]:
    by_edition, by_family, by_bank, admin, default_admin, credits = _catalog_sources(_catalog_cache_epoch())
    selected = set()
    cited_levels = defaultdict(set)
    scope_levels = defaultdict(set)
    domain_ids = defaultdict(set)
    routed_credits = {}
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
        global_route = global_route or _is_global_route(node)
        if isinstance(loc_id, str) and (loc_id.startswith(("GLOBAL-", "MARINE-")) or global_route):
            if loc_id.startswith(("GLOBAL-", "MARINE-")):
                scope = loc_id.split("-", 1)[0]
            unit = "GLOBAL" if global_route else scope
            level = node.get("admin_level")
            domain_ids[unit].add((loc_id, level if type(level) is int else None, family))
        vintage = node.get("relationship_vintage")
        source = node.get("source_edition") or node.get("source_release")
        target = node.get("target_edition") or node.get("target_release")
        if isinstance(vintage, str) and vintage.count("@") == 1 and not (source or target):
            source, target = vintage.split("@")
        outgoing = node.get("direction") == "outgoing"
        related_scopes = (parent_scope or scope, scope) if outgoing else (scope, parent_scope or scope)
        if node.get("source_loc_id") and node.get("target_loc_id"):
            related_scopes = (
                str(node["source_loc_id"]).split("-", 1)[0].upper(),
                str(node["target_loc_id"]).split("-", 1)[0].upper(),
            )
        fields = [(related_scopes[0], source), (related_scopes[1], target),
                  (scope, node.get("source_vintage"))]
        related_bank = node.get("bank_id")
        bank_bound_identity = bool(node.get("electoral_authority_scope"))
        bank_credits = (by_bank.get(related_bank, ())
                        if (node.get("relationship_id") or bank_bound_identity) and isinstance(related_bank, str) else ())
        # The bound counterpart bank narrows composite editions that also
        # contain unrelated authority-specific banks.
        exact = set(bank_credits)
        exact.update(key for idx, (own_scope, value) in enumerate(fields)
                     if isinstance(value, str) and not (bank_credits and (bank_bound_identity or idx == int(outgoing)))
                     for key in by_edition.get((own_scope, value), ()))
        selected.update(exact)
        evidence_url = node.get("source_evidence_url")
        if (not exact and isinstance(related_bank, str) and isinstance(source, str)
                and isinstance(evidence_url, str) and evidence_url.startswith("https://")
                and node.get("source_evidence_basis") in {"selected_source_edition", "selected_geometry_bank"}
                and node.get("source_authority")):
            authority = node["source_authority"]
            title = node.get("source_product") or str(family or "boundary").replace("_", " ").capitalize()
            reviewed = [credits[key] for key in by_bank.get(related_bank, ())
                        if str(credits[key].get("source_system") or "").split(" / ")[0] == authority]
            credit = {"source_system": authority, "title": title, "url": evidence_url, "edition": source}
            if len(reviewed) == 1:
                credit.update({name: reviewed[0][name] for name in ("license", "license_url", "attribution")
                               if name in reviewed[0]})
            routed_credits[related_bank, source, evidence_url] = credit
        if not exact and isinstance(loc_id, str):
            edition = node.get("source_edition")
            year = node.get("source_year") or (edition.get("source_year") if isinstance(edition, dict) else None)
            match = re.fullmatch(r"(?:census_)?((?:19|20)\d{2})", str(year or node.get("source_vintage") or ""))
            if (node.get("admin_level") is not None or family == "administrative"
                    or str(family or "").startswith("admin_")) and not global_route:
                level = str(node.get("admin_level") if node.get("admin_level") is not None else family)
                level = level.removeprefix("admin_")
                dated = set()
                if level.isdigit():
                    label = node.get("source_vintage")
                    if isinstance(label, str) and not (year and match):
                        dated = admin.get((scope, int(level), label), set())
                    if not dated:
                        dated = admin.get((scope, int(level), int(match[1]) if match else None), set())
                if len(dated) == 1:
                    selected.update(dated)
                    cited_levels[next(iter(dated))].add(int(level))
                    scope_levels[scope, int(level)].add(int(match[1]) if match else None)
                elif not match and len(default_admin.get(scope, ())) == 1:
                    selected.update(default_admin[scope])
            elif own_family and not any(value for _, value in fields) and (known := by_family.get((scope, family))) and len(known) == 1:
                selected.update(known)
        pending.extend((value, scope, family, global_route and key not in {"connections", "relationships", "aliases"})
                       for key, value in node.items()
                       if key not in {"provenance", "source_edition", "geometry", "coordinates"}
                       and isinstance(value, (dict, list)))
    unique = {}
    # A national union can cite the same source file as its constituent level.
    # Prefer the underlying product name when both appear in the selected evidence.
    products = {}
    for key in selected:
        item = credits[key]
        if item.get("url") and "country Boundary File" not in item["title"]:
            products.setdefault((item["url"], item.get("source_year"), item.get("source_system")), set()).add(item["title"])
    for key in selected:
        item = credits[key]
        titles = products.get((item.get("url"), item.get("source_year"), item.get("source_system")), set())
        if len(titles) == 1 and "country Boundary File" in item["title"]:
            item = {**item, "title": next(iter(titles))}
        credit = _present_credit(item)
        identity = tuple(credit.items())
        row = unique.setdefault(identity, credit)
        if cited_levels[key]:
            row["admin_levels"] = sorted(set(row.get("admin_levels", ())) | cited_levels[key])
    rows = [*unique.values(), *map(_present_credit, routed_credits.values())]
    if domain_ids:
        from .domain_source_credits import domain_citations
        rows.extend(_present_credit(item) for item in domain_citations(load_geometry_catalog(), domain_ids))
    if scope_levels:
        from contracts.geometry_facts import legacy_fact
        for profile in load_geometry_catalog().get("country_profiles") or []:
            unit = profile.get("country_code")
            notice = profile.get("source_notices") or {}
            for item in profile.get("identifier_sources", legacy_fact("identifier_sources", notice.get("sha256"))) or []:
                levels = [level for level in item["admin_levels"] if
                          (years := scope_levels.get((unit, level))) and
                          (item.get("source_year") in years or None in years)]
                if levels:
                    rows.append(_present_credit({**item, "admin_levels": levels}))
    dated = {(row.get("source_system"), row.get("title"), row.get("license")) for row in rows
             if row.get("source_year") or row.get("edition")}
    return sorted((row for row in rows if row.get("source_year") or row.get("edition") or
                   (row.get("source_system"), row.get("title"), row.get("license")) not in dated), key=lambda row: (
        row.get("source_system") or "", row.get("title") or "", str(row.get("source_year") or row.get("edition") or ""),
        row.get("license") or "", row.get("bank_id") or "",
    ))


def geography_source_license_summaries(payload: dict) -> list[dict]:
    """Keep full release summaries separate from the selected identity citations.

    Country banks normally produce row/family-specific citations above.  Global
    and Marine releases already carry a reviewed release-level source summary,
    alongside separately joined feature citations. Return that exact
    selected metadata under a distinct field rather than pretending that every
    listed licence belongs to a particular identity.
    """
    scopes: set[str] = set()
    pending = [payload]
    while pending:
        node = pending.pop()
        if isinstance(node, list):
            pending.extend(node)
        elif isinstance(node, dict) and not node.get("error"):
            loc_id = node.get("loc_id") or node.get("resolved_loc_id") or node.get("value")
            if isinstance(loc_id, str) and loc_id:
                scopes.add(loc_id.split("-", 1)[0].upper())
            scope = node.get("scope_id")
            if isinstance(scope, str) and scope:
                scopes.add(scope.upper())
            if _is_global_route(node):
                scopes.add("GLOBAL")
            pending.extend(value for key, value in node.items()
                           if key not in {"geometry", "coordinates", "provenance"}
                           and isinstance(value, (dict, list)))
    summaries: list[dict] = []
    for profile in load_geometry_catalog().get("domain_profiles") or []:
        if not isinstance(profile, dict):
            continue
        scope = str(profile.get("release_unit_id") or "").upper()
        summary = profile.get("package_license_summary")
        if scope not in scopes or not isinstance(summary, dict):
            continue
        summaries.append({
            "scope_id": scope,
            "release_id": profile.get("release_id"),
            "release_version": profile.get("release_version"),
            "source_systems": list(summary.get("source_systems") or []),
            "licenses": list(summary.get("licenses") or []),
            "redistribution": summary.get("redistribution"),
            "attribution_required": summary.get("attribution_required"),
            "share_alike_present": summary.get("share_alike_present"),
            "source_detail_location": summary.get("complete_source_details"),
            "citation_scope": "selected_release_summary_not_per_identity",
        })
    return sorted(summaries, key=lambda item: item["scope_id"])
