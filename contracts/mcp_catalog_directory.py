"""Compact discovery over admitted rows. A source window is a coverage candidate, never proof of an observation."""
from __future__ import annotations

import re
from calendar import monthrange
from collections import Counter
from datetime import date

from contracts.material_policy import pack_license_fields
from contracts.mcp_discovery import selectable_field_counts

from contracts.catalog_coverage import (
    coverage_contract, coverage_matches_country, normalize_geographic_levels,
    normalize_time_range, temporal_intersects,
)

FILTERS = {
    "view": {"type": "string", "enum": ["overview", "full"],
             "description": "With loc_id, overview shows up to six direct or verified-alias pack examples. Default full lists all candidates."},
    "topic": {"type": "string", "minLength": 1, "maxLength": 100,
              "description": "Search pack names, tags, source keywords and metric IDs, e.g. population."},
    "country": {"type": "string", "pattern": "^[A-Za-z]{3}$", "description": "ISO3 country, e.g. USA."},
    "geographic_level": {"type": "integer", "minimum": 0, "maximum": 6,
                         "description": "Administrative level. USA county is 2 and tract is 3. For places outside the administrative hierarchy, omit to list choices or specify one level to check overlaps."},
    "delivery": {"enum": ["stored", "remote"], "type": "string"},
    "loc_id": {"type": "string", "minLength": 3, "maxLength": 160,
               "description": "Known loc_id, e.g. USA-CO. Reports candidate join paths, not row availability."},
    **{key: {"description": f"Inclusive {key} year or ISO date.", "anyOf": [
        {"type": "integer", "minimum": 1, "maximum": 9999},
        {"type": "string", "pattern": "^[0-9]{4}(-[0-9]{2}-[0-9]{2})?$"}]} for key in ("start", "end")},
}


def validate_filters(args):
    if args.get("catalog") not in ("data", "geometry") or set(args) - {"catalog", *FILTERS}:
        raise ValueError("Choose catalog='data' or catalog='geometry' and supported filters.")
    if args["catalog"] == "geometry" and len(args) > 1:
        raise ValueError("Catalog filters apply to data only. Use get_geography for a scope or family.")
    if args.get("view", "full") not in ("overview", "full") or (
            args.get("view") == "overview" and "loc_id" not in args):
        raise ValueError("Choose full, or overview with a loc_id.")
    for key in ("country", "loc_id", "topic", "delivery"):
        if key in args and (not isinstance(args[key], str) or not args[key].strip()):
            raise ValueError(f"{key} must be a nonempty string")
    if "country" in args and not re.fullmatch("[A-Za-z]{3}", args["country"]):
        raise ValueError("country must be an ISO3 code")
    if "loc_id" in args:
        loc = args["loc_id"].upper()
        if len(loc) > 160 or not re.fullmatch(r"[A-Z]{3}(?:-[A-Z0-9_.]+)*", loc):
            raise ValueError("Use a country-scoped loc_id from get_loc_id_info")
        if args.get("country", loc[:3]).upper() != loc[:3]:
            raise ValueError("country and loc_id must agree")
    if len(args.get("topic", "")) > 100 or args.get("delivery", "stored") not in ("stored", "remote"):
        raise ValueError("Use a topic up to 100 characters and delivery='stored' or 'remote'")
    level = args.get("geographic_level", 0)
    if type(level) is not int or not 0 <= level <= 6:
        raise ValueError("geographic_level must be an integer from 0 to 6")
    for key in ("start", "end"):
        if key in args:
            value = args[key]
            if type(value) is int and 1 <= value <= 9999:
                continue
            if not isinstance(value, str) or not re.fullmatch(r"[0-9]{4}(-[0-9]{2}-[0-9]{2})?", value):
                raise ValueError(f"{key} must be a year or ISO date")
            date.fromisoformat(value if len(value) > 4 else value + "-01-01")
    normalize_time_range({k: args[k] for k in ("start", "end") if k in args})


def source_facts(sources):
    """Compute small reusable annotations once at catalog refresh."""
    tags, granularities, updated = {}, set(), []
    for source in sources:
        for tag in source.get("keywords") or []:
            if isinstance(tag, str) and tag.strip():
                tags.setdefault(tag.casefold(), tag)
        time = source.get("temporal_coverage") or {}
        if isinstance(time, dict) and (unit := time.get("granularity") or time.get("frequency")):
            granularities.add(str(unit))
        if source.get("last_updated"):
            updated.append(str(source["last_updated"]))
    return {"source_keywords": list(tags.values()), "source_granularities": sorted(granularities),
            "latest_source_update": max(updated, default=None)}


def delivery(row):
    return "remote" if row.get("access_mode") == "remote" or row.get("delivery") == "remote" else "stored"


def hosted_retrieval(item, *, free_only):
    """Summarize delivery on this connection. License terms still govern reuse."""
    lane = item["hosted_access"].get("get_data")
    if lane != "free" and (free_only or lane != "metered"):
        return "restricted"
    if item["delivery"] == "stored":
        return "direct data"
    return {"cell_index": "retrieval plan", "file_index": "download links",
            "remote_fetch": "live data"}.get(item.get("execution_type"), "check source")


def _time(row):
    time = row.get("temporal_coverage") or {}
    return time if isinstance(time, dict) else {}


def _windows(row):
    time = _time(row)
    base = {"temporal_start": time.get("start", row.get("temporal_start")),
            "temporal_end": time.get("end", row.get("temporal_end"))}
    geo = row.get("geographic_coverage") or {}
    spines = (row.get("remote_access") or {}).get("loc_id_coverage") or geo.get("indexed_spines")
    if isinstance(spines, list) and spines:
        for spine in spines:
            scope = str(spine.get("scope") or "").upper()
            yield {**base, "coverage_contract": {"worldwide": scope == "GLOBAL",
                   "countries": [scope] if scope and scope != "GLOBAL" else [],
                   "geographic_levels": spine.get("admin_levels", [])}, "scope": scope}
    elif row.get("coverage_windows"):
        yield from row["coverage_windows"]
    else:
        contract = row.get("coverage_contract") or coverage_contract(row)
        yield {**base, "coverage_contract": contract}


def _bound(value, end=False):
    # Provider availability sometimes uses month precision.
    if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}", value):
        day = monthrange(int(value[:4]), int(value[5:]))[1] if end else 1
        return f"{value}-{day:02d}"
    return value


def _matches(row, country, requested, level):
    levels, scopes = set(), {}
    uncertain = False
    matched = False
    for window in _windows(row):
        coverage = window.get("coverage_contract") or {}
        place = coverage_matches_country(coverage, country)
        try:
            period = temporal_intersects(_bound(window.get("temporal_start")), _bound(window.get("temporal_end"), True), requested)
        except ValueError:
            period = None
        if place is False or period is False:
            continue
        grains = normalize_geographic_levels(coverage if "geographic_levels" in coverage else row)["levels"]
        if level is not None and grains and level not in grains:
            continue
        if place is None or period is None or (level is not None and not grains):
            uncertain = True
            continue
        matched = True
        levels.update(grains if level is None else [level])
        scope = window.get("scope")
        if not scope and len(row.get("scopes") or []) == 1:
            scope = str(row["scopes"][0]).upper()
        if scope and (scope == "GLOBAL" or re.fullmatch("[A-Z]{3}", scope)):
            for grain in grains:
                scopes.setdefault(grain, set()).add(scope)
    return matched, uncertain, sorted(levels), scopes


def _join(location, levels, scopes, remote):
    level = location.get("admin_level")
    if level is None or not levels:
        return {"method": "unverified"}
    scopes = scopes.get(level, set())
    if level not in levels:
        descendants = remote.get("descendants", not remote) and any(g > level for g in levels)
        return {"method": "descendants" if descendants else "crosswalk_required"}
    loc = location["loc_id"]
    if level and scopes:
        scope = "GLOBAL" if re.match(r"^[A-Z]{3}-G[0-9]", loc) else loc[:3]
        if scope not in scopes:
            alias = location.get("alias")
            can_translate = not remote or "verified_alias" in remote.get("geographic_methods", [])
            if can_translate and ("GLOBAL" if scope != "GLOBAL" else loc[:3]) in scopes:
                if alias:
                    return {"method": "verified_alias", "loc_id": alias}
                if location.get("alias_status") == "unavailable":
                    return {"method": "unverified", "reason": "alias_index_unavailable"}
            return {"method": "crosswalk_required"}
    return {"method": "direct", "loc_id": loc}


def _place_overview(result, args):
    """Sample distinct subjects first. Never advertise an overlap as local data."""
    eligible = [p for p in result["packs"] if p["join"]["method"] in ("direct", "verified_alias")]
    eligible.sort(key=lambda p: (p["join"]["method"] != "direct", p["pack_id"]))
    subjects = {}
    for pack in eligible:
        subject = pack["category"] or next(iter(pack["topic_tags"]), None) or "Other"
        subjects.setdefault(str(subject), []).append(pack)
    examples = [group[0] for group in subjects.values()]
    examples.extend(p for group in subjects.values() for p in group[1:])
    examples = examples[:6]
    subject_counts = Counter({k: len(v) for k, v in subjects.items()})
    counts = result["join_summary"]
    if eligible:
        status = "candidate_joins"
    elif counts.get("unverified") or result["uncertain_pack_ids"]:
        status = "coverage_unverified"
    elif result["pack_count"]:
        status = "geography_mismatch"
    else:
        status = "no_catalog_match"
    evidence = {"observations_checked": False, "direct_coverage": "candidate" if eligible else "unknown"}
    related = {}
    candidate_scope = "Country and request filters. Pack counts describe catalog matches, not confirmed local observations."
    if result["location"].get("admin_level") is None:
        evidence["reason"] = "outside_admin_index"
        evidence["direct_coverage"] = "not_assessed"
        # Source windows were already filtered by country, topic and period.
        # A supported grain is a reason to check the graph, never a join.
        levels = Counter(level for pack in result["packs"] for level in pack["geographic_levels"]
                         if level > 0)
        subnational = sum(any(level > 0 for level in pack["geographic_levels"]) for pack in result["packs"])
        related["subnational_candidate_count"] = subnational
        candidate_scope = (
            f"Of {result['pack_count']} country-filter matches, {subnational} distinct packs list at least "
            "one subnational administrative level. A pack may appear at multiple levels. "
            "Local observations have not been checked."
        )
        if levels:
            related["admin_level_candidates"] = [
                {"geographic_level": level, "pack_count": levels[level]} for level in sorted(levels)
            ]
            related["area_guidance"] = (
                "These levels have catalog candidates in the country. Check measured overlaps at the "
                "relevant level, then request a separate overview for each related ID. Keep the area "
                "names and shares distinct. Area shares do not allocate population or observations."
            )
    return {
        "view": "overview", "location": result["location"], "coverage_status": status,
        "coverage_evidence": evidence,
        "candidate_scope": candidate_scope,
        **related,
        "join_summary": result["join_summary"], "coverage_note": result["coverage_note"],
        "candidate_count": result["pack_count"], "uncertain_count": len(result["uncertain_pack_ids"]),
        "subject_count": len(subjects), "subject_counts": dict(subject_counts.most_common(12)),
        "joinable_candidate_count": len(eligible),
        "pack_count": len(examples), "packs": examples,
        "full_catalog_arguments": {**args, "catalog": "data", "view": "full"},
    }


def directory(rows, args, access, location=None, *, brief=False):
    """Use coupled source windows so different sources cannot lend each other years or levels."""
    country = (args.get("country") or args.get("loc_id", "")[:3]).upper()
    requested = normalize_time_range({k: args[k] for k in ("start", "end") if k in args})
    topic = args.get("topic", "").strip().casefold()
    brief = brief and not location
    packs, uncertain = [], []
    for row in rows:
        kind = delivery(row)
        if args.get("delivery", kind) != kind:
            continue
        remote = row.get("remote_access") or {}
        metrics = row.get("metric_ids") or list(remote.get("metrics") or {})
        tags = list(dict.fromkeys([*(row.get("topic_tags") or []), *(row.get("categories") or []),
                                   *(row.get("source_keywords") or [])]))
        if "events" in (row.get("data_types") or []) or (row.get("product_policy") or {}).get("query_profile") == "event_data":
            tags = list(dict.fromkeys(["disasters", "events", *tags]))
        if topic:
            corpus = " ".join(str(v) for v in [row["pack_id"], row.get("pack_name"), row.get("category"),
                              row.get("description"), row.get("short_description"), *tags, *metrics] if v)
            if not re.search(r"\b" + re.escape(topic.replace("_", " ")), corpus.casefold().replace("_", " ")):
                continue
        matched, unknown, levels, scopes = _matches(row, country, requested, args.get("geographic_level"))
        if not matched:
            if unknown:
                uncertain.append(row["pack_id"])
            continue
        geo = row.get("coverage_contract") or coverage_contract(row)
        countries = geo.get("countries") or []
        time = _time(row)
        questions = row.get("sample_questions") or row.get("example_questions") or []
        if isinstance(questions, str):
            questions = [questions]
        terms = pack_license_fields(row)
        item = {
            "pack_id": row["pack_id"], "name": row.get("pack_name") or row["pack_id"],
            "description": row.get("description") or row.get("short_description") or "",
            "category": row.get("category") or next(iter(row.get("categories") or []), None),
            "topic_tags": tags[:6], "geographic_levels": levels,
            "coverage": {"worldwide": geo.get("worldwide"), "country_count": len(countries) or None,
                         **({"countries": countries} if 0 < len(countries) <= 8 else {})},
            "temporal_coverage": {"start": time.get("start", row.get("temporal_start")),
                                  "end": time.get("end", row.get("temporal_end")),
                                  "granularity": time.get("granularity") or row.get("source_granularities") or None},
            "metric_count": len(metrics) or row.get("metric_count"), "source_count": row.get("source_count"),
            "delivery": kind, "hosted_access": access(row), "license": row.get("license"),
            **terms,
            "download_available": row.get("downloadable_available", (row.get("download") or {}).get("available")),
            "updated": row.get("build_published_at") or row.get("latest_source_update") or remote.get("metric_coverage_checked"),
            "recommended_use": next(iter(questions), None) or row.get("default_question") or remote.get("summary"),
            "related_packs": row.get("related_packs") or [], "related_bridges": row.get("related_bridges") or [],
        }
        counts = row.get("field_counts")
        if not counts and not brief:
            records = {key: record for source in row.get("sources") or [] if isinstance(source, dict)
                       and isinstance(source.get("metrics"), dict) for key, record in source["metrics"].items()}
            if isinstance(row.get("metrics"), dict):
                records = {**row["metrics"], **records}
            counts = selectable_field_counts(records)
        if counts:
            item["field_counts"] = counts
        if item["download_available"] and (row.get("download") or {}).get("selection_url"):
            item["download_selection_url"] = row["download"]["selection_url"]
        if kind == "remote":
            item.update(bridge_type="remote_data", execution_type=row.get("execution_type", "remote_fetch"), source_release=row.get("source_release"),
                        runtime_status=row.get("runtime_status") or "admitted")
            item["remote_limits"] = remote.get("limits") or {
                key: remote[key] for key in ("direct_values", "direct_requests", "max_regions", "max_months",
                                               "max_metrics") if key in remote}
        if kind == "remote" or row.get("source_coverage"):
            item.update({key: row[key] for key in ("access_mode", "access_label", "provider", "grid_resolution",
                         "geographic_coverage", "source_coverage") if row.get(key) is not None})
        if location:
            item["join"] = _join(location, levels, scopes, remote)
            if args.get("view") == "overview":
                item = {**{key: item[key] for key in (
                    "pack_id", "name", "category", "topic_tags", "temporal_coverage", "geographic_levels",
                    "delivery", "hosted_access", "license", "join")}, **terms,
                        **({"execution_type": item["execution_type"]} if "execution_type" in item else {})}
        if brief:
            # Keep all access, license, provider and delivery facts on the first scan.
            detail = {"description", "recommended_use", "related_packs", "related_bridges",
                      "field_counts", "metric_count", "source_count", "updated", "topic_tags"}
            item = {k: v for k, v in item.items() if k not in detail and v not in (None, [], {})}
        packs.append(item)
    result = {"packs": packs, "pack_count": len(packs), "uncertain_pack_ids": uncertain}
    if requested or country or args.get("geographic_level") is not None:
        result["coverage_note"] = ("At least one source window matches the filters. Dates are pack-wide. "
                                   "Check a source and metric for exact years. Uncertain IDs lack enough metadata.")
    if location:
        counts = Counter(pack["join"]["method"] for pack in packs)
        note = (
            f"{len(packs)} catalog candidates. {counts['direct']} support a direct join at this level "
            f"and {counts['verified_alias']} use a verified alias. "
            "These counts describe possible joins, not confirmed observations. "
            "Dates are pack-wide. Check source years, boundary editions and actual rows before joining."
        )
        if not packs:
            note = ("Coverage metadata is incomplete for this selection." if uncertain else
                    "No catalog entry matched these filters. Try a broader period, topic or geographic level.")
            if location.get("admin_level") is None:
                note += " This identifier has no administrative level. Direct coverage was not assessed."
        elif location.get("admin_level") is None:
            note = (
                "This identifier has no administrative level. This search checks administrative joins only. "
                "Whether any datasets publish directly for this place remains an open question."
            )
        elif not counts["direct"] and not counts["verified_alias"]:
            note += " The geographic level or identifier could not be matched directly. Data may exist at another level."
        result.pop("coverage_note", None)
        result = {"location": location, "join_summary": dict(counts), "coverage_note": note, **result}
        if args.get("view") == "overview":
            return _place_overview(result, args)
    return result
