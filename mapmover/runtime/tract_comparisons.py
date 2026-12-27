"""Read release-pinned Census relationships and construct whole-tract comparison groups."""

from __future__ import annotations

from collections import defaultdict
from functools import lru_cache
import hashlib
import json
import logging
import re

import duckdb

from ..duckdb_helpers import is_cloud_mode, path_to_uri, run_rows

TRACT = re.compile(r"USA-[A-Z]{2}-[0-9]{3}-[0-9]{6}")
COUNTY = re.compile(r"USA-[A-Z]{2}-[0-9]{3}")
YEARS = (2000, 2010, 2020)
_LOG = logging.getLogger(__name__)


@lru_cache(maxsize=8)
def _verified_local(path, expected, size, modified):
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
            raise ValueError("The installed tract relationship file failed verification")
    return path


def _installed_reference():
    """Use the selected graph even when a reference tier lacks full shape indexes."""
    from ..paths import DATA_ROOT
    from .geometry_catalog import load_geometry_catalog

    profiles = [p for p in load_geometry_catalog().get("country_profiles", [])
                if p.get("country_code") == "USA" and p.get("release_status") == "installed_reference"]
    if not profiles:
        return None, {}
    profile, = profiles
    version = profile.get("release_version", "")
    name = f"geometry/countries/USA/releases/{version}/reference_graph/manifest.json"
    path = (DATA_ROOT / name).resolve()
    if (not re.fullmatch(r"[0-9]+[.][0-9]+[.][0-9]+", version)
            or profile.get("reference_graph_manifest") != name
            or not path.is_relative_to(DATA_ROOT.resolve())):
        raise ValueError("Unsafe installed geometry selection")
    stat = path.stat()
    _verified_local(path, profile.get("reference_graph_manifest_sha256"), stat.st_size, stat.st_mtime_ns)
    manifest = json.loads(path.read_bytes())
    if manifest.get("country") != "USA":
        raise ValueError("Wrong reference country")
    return path.parent, manifest


def _bank():
    from .reference_graph import graph_root_for_loc_id, _graph_json, _lifecycle_artifact

    root = graph_root_for_loc_id("USA")
    if root:
        manifest = _graph_json(root / "manifest.json") or {}
    elif not is_cloud_mode():
        root, manifest = _installed_reference()
    else:
        return None
    record = manifest.get("tract_relationships")
    if not isinstance(record, dict) or record.get("contract") != "tract_relationships_v1":
        return None
    if (not re.fullmatch(r"[0-9a-f]{64}", str(record.get("sha256", "")))
            or not isinstance(record.get("sources"), list)
            or not isinstance(record.get("file"), str)
            or any(not isinstance(s, dict) or not isinstance(s.get("rows"), int) or not s.get("url")
                   for s in record["sources"])
            or [(s.get("from_year"), s.get("to_year")) for s in record["sources"]]
            != [(2000, 2010), (2010, 2020)]):
        raise ValueError("Invalid relationship manifest")
    path = _lifecycle_artifact(root, manifest, record)
    if not is_cloud_mode():
        stat = path.stat()
        _verified_local(path, record["sha256"], stat.st_size, stat.st_mtime_ns)
    return path_to_uri(path), record


@lru_cache(maxsize=512)
def _single_tract_rows(uri, pin, loc_id):
    # The two decennial transitions share a small release-pinned file. Read it once per tract.
    return run_rows("""SELECT from_loc_id, to_loc_id, part_land_m2, from_land_m2, to_land_m2,
                       part_water_m2, source_line, to_year FROM read_parquet(?)
                       WHERE from_loc_id = ? OR to_loc_id = ? ORDER BY source_line""", [uri, loc_id, loc_id])


def direct_links(ids, year):
    """Return a batch of both directions of one transition. Each area share uses its own denominator."""
    ids = sorted({loc for loc in ids if isinstance(loc, str) and TRACT.fullmatch(loc)})
    if not ids or year not in (2010, 2020):
        return {}
    try:
        bank = _bank()
        if not bank:
            return {}
        uri, record = bank
        if len(ids) == 1:
            rows = [r[:-1] for r in _single_tract_rows(uri, record["sha256"], ids[0]) if r[-1] == year]
        else:
            rows = run_rows("""SELECT from_loc_id, to_loc_id, part_land_m2, from_land_m2, to_land_m2,
                          part_water_m2, source_line
                          FROM read_parquet(?) WHERE to_year = ?
                          AND (from_loc_id IN (SELECT unnest(?)) OR to_loc_id IN (SELECT unnest(?)))
                          ORDER BY source_line""", [uri, year, ids, ids])
    except (OSError, RuntimeError, ValueError, duckdb.Error):
        _LOG.warning("Tract comparison evidence unavailable", exc_info=True)
        return {}
    by_id = {loc: {"before": [], "after": []} for loc in ids}
    for old, new, land, old_total, new_total, water, line in rows:
        link = {"from_loc_id": old, "to_loc_id": new, "part_land_m2": land, "part_water_m2": water,
                "from_land_share": land / old_total if old_total else None,
                "to_land_share": land / new_total if new_total else None, "source_line": line}
        if old in by_id:
            by_id[old]["before"].append(link)
        if new in by_id:
            by_id[new]["after"].append(link)
    result = {}
    for loc, sides in by_id.items():
        before, after = sides["before"], sides["after"]
        if not (before or after):
            continue
        outgoing = [e for e in before if e["part_land_m2"] > 0]
        incoming = [e for e in after if e["part_land_m2"] > 0]
        same = next((e for e in outgoing if e["to_loc_id"] == loc), None)
        if not incoming and not outgoing:
            status = "no_land_overlap"
        elif not before:
            status = "new_code"
        elif not after:
            status = "discontinued_code"
        elif not same:
            status = "no_shared_land_under_same_code"
        elif len(outgoing) == len(incoming) == 1 and same["from_land_share"] == same["to_land_share"] == 1:
            status = "same_reported_land"
        else:
            status = "land_overlap_differs"
        if (status == "land_overlap_differs" and same
                and min(same["from_land_share"] or 0, same["to_land_share"] or 0) >= .99):
            status = "negligible_land_change"
        links = {edge["source_line"]: edge for edge in before + after}
        ordered = sorted(links.values(), key=lambda e: (-e["part_land_m2"], e["source_line"]))
        result[loc] = {"from_year": year - 10, "to_year": year, "land_comparison": status,
                       **({"land_share_threshold": 0.99,
                           "interpretation": "At least 99% of each edition's land overlaps. This does not measure population change."}
                          if status == "negligible_land_change" else {}),
                       "outgoing_land_links": len(outgoing), "incoming_land_links": len(incoming),
                       "same_code_share_before": same["from_land_share"] if same else None,
                       "same_code_share_after": same["to_land_share"] if same else None,
                       "links": ordered, "link_count": len(ordered),
                       "source_url": next((s["url"] for s in record["sources"] if s["to_year"] == year), None)}
    return result


def _components(rows, loc_id, start, end, min_share):
    """Union dated nodes nationally, then select whole components touching the requested area."""
    parents = {}
    sizes = {}
    omitted = set()
    seen = defaultdict(set)
    water = set()
    lo, hi = sorted((start, end))

    def find(x):
        while parents[x] != x:
            parents[x] = parents[parents[x]]
            x = parents[x]
        return x

    for year, old, new, land, old_land, new_land in rows:
        left, right = (year, old), (year + 10, new)
        for node, total in ((left, old_land), (right, new_land)):
            if not total:
                water.add(node)
            if node not in parents:
                parents[node] = node
                sizes[node] = 1
        if not land:
            continue
        if min_share and land < min_share * min(old_land, new_land):
            omitted.update((left, right))
            continue
        seen[left].add(year)
        seen[right].add(year)
        x, y = find(left), find(right)
        if x != y:
            if sizes[x] < sizes[y]:
                x, y = y, x
            parents[y] = x
            sizes[x] += sizes[y]

    # A county request includes areas on either endpoint, even across a county code change.
    def requested(node):
        year, loc = node
        return year in (start, end) and (loc == loc_id or loc.startswith(loc_id + "-"))

    selected = {find(node) for node in parents if requested(node)}
    members = defaultdict(list)
    for node in parents:
        root = find(node)
        if root in selected:
            members[root].append(node)
    groups = []
    for nodes in members.values():
        by_year = {year: [] for year in range(lo, hi + 1, 10)}
        missing = False
        for node in nodes:
            year, loc = node
            by_year[year].append(loc)
            if (year > lo and year - 10 not in seen[node]) or (year < hi and year not in seen[node]):
                missing = True
        for locs in by_year.values():
            locs.sort()
        old, new = by_year[start], by_year[end]
        if not old or not new or missing:
            kind = "incomplete"
        elif len(old) == len(new) == 1:
            kind = "one_to_one"
        elif len(old) == 1:
            kind = "split"
        elif len(new) == 1:
            kind = "merge"
        else:
            kind = "many_to_many"
        reason = ("no_land" if all(node in water for node in nodes) else
                  "missing_land_link" if missing else "filtered_links" if omitted.intersection(nodes) else None)
        group = {"relationship": kind, "from_ids": old, "to_ids": new,
                 "all_land_links_retained": reason is None,
                 "crosses_county": len({loc[:10] for _, loc in nodes}) > 1}
        if reason:
            group["caution"] = reason
        if hi - lo == 20:
            group["via_2010_ids"] = by_year[2010]
        groups.append(group)
    return sorted(groups, key=lambda x: (not x["from_ids"], x["from_ids"], x["to_ids"]))


def _error(code, message):
    return {"ok": False, "error": {"code": code, "message": message}}


def compare_tracts(loc_id: str, from_year: int, to_year: int, *, min_share: float = 0.0,
                   offset: int = 0, limit: int = 100) -> dict:
    """Research-only whole-area groupings. Does not redistribute observations."""
    from mapmover.resource_policy import current_policy

    maximum = current_policy().ceiling(100)
    loc_id = loc_id.strip().upper() if isinstance(loc_id, str) else ""
    if (not (COUNTY.fullmatch(loc_id) or TRACT.fullmatch(loc_id))
            or any(type(y) is not int or y not in YEARS for y in (from_year, to_year))
            or from_year == to_year or type(min_share) not in (float, int) or not 0 <= min_share <= 1
            or type(offset) is not int or offset < 0 or type(limit) is not int or limit < 1
            or (maximum is not None and limit > maximum)):
        return _error("invalid_tract_query", "Use a USA county or tract, distinct boundary years 2000, 2010 or 2020, "
                      "min_share between 0 and 1, nonnegative offset and "
                      + (f"limit 1 through {maximum}." if maximum else "a positive limit."))
    try:
        bank = _bank()
        if not bank:
            return _error("tract_relationships_unavailable", "Install USA geometry with Census tract relationship evidence.")
        uri, record = bank
        lo, hi = sorted((from_year, to_year))
        rows = run_rows("""SELECT from_year, from_loc_id, to_loc_id, part_land_m2, from_land_m2, to_land_m2
                           FROM read_parquet(?) WHERE from_year >= ? AND to_year <= ?""", [uri, lo, hi])
        sources = [s for s in record["sources"] if lo <= s["from_year"] and s["to_year"] <= hi]
        if not sources or len(rows) != sum(s["rows"] for s in sources):
            raise ValueError("Incomplete tract relationship table")
    except (OSError, RuntimeError, ValueError, duckdb.Error):
        _LOG.warning("USA tract relationship evidence unavailable", exc_info=True)
        return _error("tract_relationships_unavailable", "Could not verify the selected USA tract relationship evidence.")
    groups = _components(rows, loc_id, from_year, to_year, min_share)
    if not groups:
        return _error("tract_not_covered", "No relationships for this ID in the requested editions. "
                      "The 2000 to 2010 file excludes the island-area supplements.")
    more = offset + limit < len(groups)
    summary = {"cross_county_groups": sum(g["crosses_county"] for g in groups),
               "complete_land_groups": sum(g["all_land_links_retained"] for g in groups)}
    for key in ("from_ids", "to_ids"):
        members = [member for g in groups for member in g[key]]
        summary[key] = {"members": len(members), "inside_request": sum(
            member == loc_id or member.startswith(loc_id + "-") for member in members)}
    return {"ok": True, "loc_id": loc_id, "from_year": from_year, "to_year": to_year,
            "min_share": min_share, "summary": summary, "total_groups": len(groups), "offset": offset, "limit": limit,
            "groups": groups[offset:offset + limit], "truncated": more,
            "next_offset": offset + limit if more else None, "sources": sources,
            "method": "Connected whole tracts across adjacent Census editions. A link must have positive land "
                      "and meet min_share of at least one side. Cross-county links can expand the area.",
            "limitations": ("The 2000-2010 table excludes island-area supplements. " if lo == 2000 else "")
                           + "Relationships cover the requested decennial editions only. Check any intervening "
                             "or later boundary edition used by your observations.",
            "guidance": "Check all group members before combining comparable counts. Recompute rates from "
                        "numerators and denominators. Never sum medians or apply land shares as population weights. "
                        "Filtered groups are exploratory. A one-to-one link alone does not establish identical boundaries."}


@lru_cache(maxsize=4)
def _ct_index(path, pin):
    """Match unique identical footprints in the selected CT run bank without reading WKB."""
    from .detail_temporal_release import _parquet_rows
    rows = _parquet_rows(path, filters={}, columns=["loc_id", "geometry_hash", "first_y", "last_y"], limit=50001)
    if len(rows) > 50000:
        raise ValueError("Incomplete Connecticut tract index")
    before, after = defaultdict(list), defaultdict(list)
    for row in rows:
        loc, digest = row["loc_id"], row["geometry_hash"]
        if not digest or not loc.startswith("USA-CT-") or not TRACT.fullmatch(loc):
            continue
        for year, side in ((2021, before), (2022, after)):
            if row["first_y"] <= year <= row["last_y"]:
                side[digest].append(loc)
    matches = {}
    for digest in before.keys() & after.keys():
        if len(before[digest]) != 1 or len(after[digest]) != 1:
            continue
        old, new = before[digest][0], after[digest][0]
        if old == new or old[-6:] != new[-6:]:
            continue
        link = dict(from_loc_id=old, to_loc_id=new, from_year=2021, to_year=2022,
                    basis="identical_geometry_hash", relationship="planning_region_recode",
                    geometry_hash=digest)
        matches[old] = matches[new] = link
    return matches


def ct_tract_links():
    from .detail_temporal_mcp import selected
    from .detail_temporal_routes import members, RUNS
    try:
        detail = selected("USA-CT")
        if not detail or not detail[0].get("route_based"):
            return {}
        selection = detail[0]
        banks = []
        for year in (2021, 2022):
            route = selection["routes"][(3, year, "USA-CT")]
            if route.get("storage_backend") != RUNS:
                return {}
            banks.append((members(selection, route)[1], route["geometry_index_sha256"]))
        return _ct_index(*banks[0]) if banks[0] == banks[1] else {}
    except (OSError, ValueError, KeyError, RuntimeError, duckdb.Error):
        _LOG.warning("Connecticut tract recode evidence unavailable", exc_info=True)
        return {}


def _two_step_evidence(earlier, later):
    """Join the two published transitions on the same 2010 tract, without estimating endpoint shares."""
    def edges(item, year, endpoint):
        for group in item.get("tract_relationships", []):
            if group["to_year"] != year or group["from_year"] != year - 10:
                continue
            for edge in group["links"]:
                if edge[endpoint] == item["loc_id"] and edge["part_land_m2"] > 0:
                    yield dict(edge, from_year=year - 10, to_year=year, source_url=group["source_url"])

    first = {e["to_loc_id"]: e for e in edges(earlier, 2010, "from_loc_id")}
    last = {e["from_loc_id"]: e for e in edges(later, 2020, "to_loc_id")}
    middle = sorted(first.keys() & last.keys())
    if not middle:
        return None
    return {"basis": "census_tract_relationship_path", "from_year": 2000, "to_year": 2020,
            "from_loc_id": earlier["loc_id"], "to_loc_id": later["loc_id"],
            "path_count": len(middle), "truncated": len(middle) > 10,
            "paths": [{"via_loc_id": loc, "steps": [first[loc], last[loc]]} for loc in middle[:10]],
            "comparison_scope": "Each step measures land overlap between adjacent editions. A path does not "
                                "prove endpoint overlap. Do not multiply shares or use them as population weights."}


def pair_evidence(left, right, left_when, right_when):
    """Preserve chronology and distinguish edition evidence from a spatial predicate."""
    a, b = left["loc_id"], right["loc_id"]
    if not (TRACT.fullmatch(a) and TRACT.fullmatch(b)):
        return None
    if left_when and right_when:
        if left_when > right_when:
            return pair_evidence(right, left, right_when, left_when)
        if 2000 <= left_when.year < 2010 and 2020 <= right_when.year < 2030:
            return _two_step_evidence(left, right)
    for item in (left, right):
        recode = item.get("tract_recode")
        if recode and {recode["from_loc_id"], recode["to_loc_id"]} == {a, b}:
            return dict(recode, comparison_scope=(
                "Identical footprints verified for 2021 and 2022 only. Check other editions separately."
            ))
        for group in item.get("tract_relationships", []):
            for edge in group["links"]:
                if {edge["from_loc_id"], edge["to_loc_id"]} != {a, b} or not edge["part_land_m2"]:
                    continue
                old_when, new_when = (left_when, right_when) if edge["from_loc_id"] == a else (right_when, left_when)
                if old_when and not group["from_year"] <= old_when.year < group["to_year"]:
                    continue
                if new_when and not group["to_year"] <= new_when.year < group["to_year"] + 10:
                    continue
                return dict(edge, from_year=group["from_year"], to_year=group["to_year"],
                            basis="census_tract_relationship", source_url=group["source_url"])
    return None
