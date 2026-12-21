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


def _desktop_bank():
    """Read only Launcher-installed US reference payloads, never remote paths."""
    from ..paths import DATA_ROOT

    library = DATA_ROOT / "geometry_downloads"
    found = []
    for package, tier in (("united-states-reference-lite", "lite"),
                          ("united-states-geometry-display", "display"),
                          ("united-states-geometry-detail", "detail")):
        root = library / package
        sidecar = root / "geometry.json"
        if not sidecar.is_file():
            continue
        meta = json.loads(sidecar.read_bytes())
        if not isinstance(meta, dict):
            raise ValueError("Invalid geometry sidecar")
        record = meta.get("tract_relationships")
        if record is None:
            continue
        member = "reference/tract_relationships.parquet"
        if not isinstance(meta.get("files"), list):
            raise ValueError("Missing installed file inventory")
        rows = [row for row in meta["files"] if isinstance(row, dict)
                and row.get("archive_path") == member]
        path = (root / member).resolve()
        if (meta.get("profile") != "downloadable_geometry_package" or meta.get("country_code") != "USA"
                or meta.get("package_id") != package or meta.get("package_tier") != tier
                or not isinstance(record, dict) or record.get("file") != member
                or not path.is_relative_to(root.resolve()) or len(rows) != 1
                or not isinstance(record.get("sha256"), str)
                or rows[0].get("component") != "reference" or rows[0].get("sha256") != record.get("sha256")
                or rows[0].get("size_bytes") != path.stat().st_size):
            raise ValueError("Invalid installed tract relationship inventory")
        found.append((root, {"tract_relationships": record, "output_hashes": {member: record["sha256"]}}))
    if len({m["tract_relationships"]["sha256"] for _, m in found}) > 1:
        raise ValueError("Installed geometry packages disagree on tract relationships")
    return found[0] if found else (None, {})


def _bank():
    from .reference_graph import graph_root_for_loc_id, _graph_json, _lifecycle_artifact

    root = graph_root_for_loc_id("USA")
    if root:
        manifest = _graph_json(root / "manifest.json") or {}
    elif not is_cloud_mode():
        root, manifest = _desktop_bank()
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
        links = {edge["source_line"]: edge for edge in before + after}
        ordered = sorted(links.values(), key=lambda e: (-e["part_land_m2"], e["source_line"]))
        result[loc] = {"from_year": year - 10, "to_year": year, "land_comparison": status,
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
    loc_id = loc_id.strip().upper() if isinstance(loc_id, str) else ""
    if (not (COUNTY.fullmatch(loc_id) or TRACT.fullmatch(loc_id))
            or any(type(y) is not int or y not in YEARS for y in (from_year, to_year))
            or from_year == to_year or type(min_share) not in (float, int) or not 0 <= min_share <= 1
            or type(offset) is not int or offset < 0 or type(limit) is not int or not 1 <= limit <= 100):
        return _error("invalid_tract_query", "Use a USA county or tract, distinct boundary years 2000, 2010 or 2020, "
                      "min_share between 0 and 1, nonnegative offset and limit 1 through 100.")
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
