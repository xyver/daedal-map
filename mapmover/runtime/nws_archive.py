"""Query installed NWS archive editions which supply the lifecycle and spatial indexes."""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from mapmover.duckdb_helpers import build_guarded_connection, is_cloud_mode

SOURCE = "nws_alerts_historical"
MODES = ("alerts", "revisions", "event_count", "bulletin_text")
FIELDS = {"event", "phenomenon_code", "significance_code", "wfo", "product_id", "warning_id",
          "event_id", "status"}
REGION = re.compile(r"USA(?:-[A-Z]{2}(?:-[0-9]{3})?|-(?:NWSZ|NWSFZ)-[A-Z]{2}Z[0-9]{3})?")


def _instant(value, end=False):
    """A calendar date/year denotes its entire UTC period. A timestamp is an instant."""
    s = str(value)
    if re.fullmatch(r"[0-9]{4}", s):
        return (datetime(int(s) + int(end), 1, 1, tzinfo=timezone.utc)
                - timedelta(microseconds=int(end)))
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", s):
        return datetime.fromisoformat(s).replace(tzinfo=timezone.utc) + (
            timedelta(days=1, microseconds=-1) if end else timedelta())
    if not re.match(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ]", s):
        raise ValueError("Use a year, ISO date or ISO timestamp.")
    dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def prepare(metric, filters, coverage):
    if metric not in MODES or not isinstance(filters, dict):
        raise ValueError("Choose one archive metric and supply filters.")
    equals = filters.get("equals", {})
    if not isinstance(equals, dict):
        raise ValueError("Expected an equals object.")
    if metric == "bulletin_text":
        from .nws_bulletins import validate_request
        if set(filters) - {"equals", "bulletin_offset"} or set(equals) != {"product_id"}:
            raise ValueError("Look up bulletin_text by equals.product_id only.")
        ids = equals["product_id"]
        ids = [ids] if isinstance(ids, str) else ids
        offset = filters.get("bulletin_offset", 0)
        validate_request(ids, offset)
        return dict(metric=metric, ids=ids, offset=offset)
    if set(filters) - {"time", "region_ids", "point", "time_mode", "spatial_mode", "equals"}:
        raise ValueError("Unsupported archive filter.")
    regions = filters.get("region_ids", [])
    point = filters.get("point")
    if (not isinstance(regions, list) or len(regions) > 25 or ("region_ids" in filters and not regions) or
            any(not isinstance(r, str) or not REGION.fullmatch(r) for r in regions)):
        raise ValueError("Use USA, state, county or NWS zone loc_ids.")
    spatial = filters.get("spatial_mode", "any")
    if spatial not in ("any", "targeted", "overlap"):
        raise ValueError("spatial_mode must be any, targeted or overlap.")
    if "point" in filters:
        if (regions or spatial == "targeted" or not isinstance(point, dict)
                or set(point) != {"lat", "lon"} or any(
                    type(point[k]) not in (int, float) or not -bound <= point[k] <= bound
                    for k, bound in (("lat", 90), ("lon", 180)))):
            raise ValueError("Use one point with valid lat and lon, without region_ids or targeted mode.")
    elif spatial != "any" and (not regions or "USA" in regions):
        raise ValueError("Spatial modes require a state, county, zone or point.")
    if spatial == "overlap" and any(r.startswith("USA-NWS") for r in regions):
        raise ValueError("Native polygon overlap is indexed for states, counties and points.")
    normalized = {}
    for field, values in equals.items():
        values = values if isinstance(values, list) else [values]
        if (field not in FIELDS or not 1 <= len(values) <= 25 or
                any(not isinstance(v, str) or not v.strip() or len(v) > 256 for v in values)):
            raise ValueError("Invalid archive equality filter or value.")
        normalized[field] = values
    mode = filters.get("time_mode", "active")
    if mode not in ("active", "issued", "started"):
        raise ValueError("time_mode must be active, issued or started.")
    time = filters.get("time")
    if not isinstance(time, dict) or set(time) - {"granularity"} not in ({"value"}, {"start", "end"}):
        raise ValueError("Use time.value or a bounded time.start and time.end.")
    lo = _instant(time.get("value", time.get("start")))
    hi = _instant(time.get("value", time.get("end")), True)
    first, last = _instant(coverage["start"]), _instant(coverage["end"], True)
    if lo > hi or lo > last or hi < first:
        raise ValueError("Requested dates are reversed or outside the archive.")
    return dict(metric=metric, regions=list(dict.fromkeys(regions)), point=point, spatial=spatial,
                mode=mode, lo=max(lo, first), hi=min(hi, last), clipped=lo < first or hi > last,
                equals=normalized)


def archive_uri(path: Path) -> str:
    """Use the active catalog lane, never a local draft fallback on a hosted node."""
    if not is_cloud_mode():
        return str(path)
    from mapmover.paths import DATA_ROOT
    from .published_artifacts import resolve_data_artifact_uri
    # Cache only the reusable ID index. Keep annual text and spatial objects
    # on range reads even if a small edition fits the default cache budget.
    budget = 32 * 1024 * 1024 if path.name == "bulletin_index.parquet" else 0
    try:
        return resolve_data_artifact_uri(path, data_root=DATA_ROOT, lane="active", max_bytes=budget)
    except ValueError as exc:
        raise OSError("Invalid published NWS archive path") from exc


def _point_ids(db, root, point):
    import shapely
    lon, lat = point["lon"], point["lat"]
    cursor = db.execute("""
        select event_id, geometry from read_parquet(?)
        where bbox_min_lon <= ? and bbox_max_lon >= ? and bbox_min_lat <= ? and bbox_max_lat >= ?
    """, [archive_uri(root / "spatial/native_polygons.parquet"), lon, lon, lat, lat])
    matches = []
    while batch := cursor.fetchmany(512):
        shapes = shapely.from_wkb([bytes(row[1]) for row in batch])
        matches.extend(row[0] for row, hit in zip(batch, shapely.intersects_xy(shapes, lon, lat)) if hit)
    return matches


def _spatial(db, root, plan):
    if plan["point"]:
        ids = _point_ids(db, root, plan["point"])
        native = ("select unnest(?::varchar[]) event_id, 'native_point' evidence, "
                  "null::integer boundary_year, null::varchar matched_region")
        if plan["spatial"] == "overlap":
            return native, [ids]
        from .nws_point_areas import resolve_point_areas

        areas, unavailable = resolve_point_areas(plan["point"], plan["lo"], plan["hi"])
        plan["point_areas"], plan["unavailable_point_areas"] = areas, unavailable
        if not areas:
            return native, [ids]
        # A county intersecting a warning polygon or a forecast zone cannot
        # establish coverage of this point. Join only direct source targets.
        terms, params = [], [ids]
        for area in areas:
            kind = area["kind"]
            evidence = "direct_county" if kind == "county" else "direct_zone"
            point_evidence = "point_" + kind
            if area["boundary_basis"] == "current_boundary_comparison":
                point_evidence += "_current_comparison"
            terms.append("(?, ?, ?)")
            params.extend((area["loc_id"], evidence, point_evidence))
        explicit = f"""select e.event_id, point_area.point_evidence, e.boundary_year, e.loc_id
            from (values {", ".join(terms)}) point_area(loc_id, evidence, point_evidence)
            join read_parquet(?) e using (loc_id, evidence)
            where e.loc_id in ({", ".join("?" for _ in areas)})"""
        params.append(archive_uri(root / "spatial/explicit_areas.parquet"))
        params.extend(area["loc_id"] for area in areas)
        return f"{native} union all {explicit}", params
    if not plan["regions"] or "USA" in plan["regions"]:
        return None, []
    parts, args = [], []
    # Separate state prefixes and exact IDs so the sorted county files can be
    # pruned and multi-place requests do not need a nested loop over every row.
    for states in (False, True):
        regions = [r for r in plan["regions"] if (len(r) == 6) == states]
        if not regions:
            continue
        # Give Parquet explicit bounds on the sorted physical column. The join
        # alone, especially left(column,6), cannot reliably prune row groups.
        def region_filter(column):
            if states:
                return " or ".join(f"({column} >= ? and {column} < ?)" for _ in regions)
            return " or ".join(f"{column} = ?" for _ in regions)

        bounds = [v for r in regions for v in (r, r + "~")] if states else regions
        if plan["spatial"] != "overlap":
            key = "left(loc_id,6)" if states else "loc_id"
            parts.append(f"""select event_id, evidence, boundary_year, matched_region from read_parquet(?)
                join (select unnest(?::varchar[]) matched_region) on {key}=matched_region
                where {region_filter("loc_id")}""")
            args += [archive_uri(root / "spatial/explicit_areas.parquet"), regions, *bounds]
        if plan["spatial"] != "targeted" and any(not r.startswith("USA-NWS") for r in regions):
            key = "left(county_loc_id,6)" if states else "county_loc_id"
            parts.append(f"""select event_id,
                case when small_overlap then 'polygon_small_overlap' else 'polygon_overlap' end
                || case when boundary_basis='fixed_2026_comparison' then '_fixed_2026' else '' end as evidence,
                boundary_year, matched_region from read_parquet(?)
                join (select unnest(?::varchar[]) matched_region) on {key}=matched_region
                where {region_filter("county_loc_id")}""")
            args += [archive_uri(root / "spatial/county_intersections.parquet"), regions, *bounds]
    return " union all ".join(parts), args


def search(db, root, plan, limit, offset):
    """Filter states before grouping. One warning may have multiple affected areas."""
    spatial, args = _spatial(db, root, plan)
    time_col = {"issued": "product_issued_at", "started": "effective_start",
                "active": "effective_start"}[plan["mode"]]
    if plan["mode"] == "active":
        where = ["effective_start <= ?", "effective_end > ?"]
        bounds = [plan["hi"], plan["lo"]]
    else:
        where = [f"{time_col} between ? and ?"]
        bounds = [plan["lo"], plan["hi"]]
    if plan["mode"] != "issued":
        where.append("effective_start < effective_end")
    if spatial:
        match = """select event_id, list_sort(list(distinct evidence)) matched_via,
                     list_sort(list(distinct matched_region) filter(where matched_region is not null)) matched_region_ids,
                     list_sort(list(distinct boundary_year) filter(where boundary_year is not null)) boundary_years
                     from (""" + spatial + """) group by event_id"""
        evidence = "m.matched_via, m.boundary_years, m.matched_region_ids"
    else:
        match = ""
        evidence = "['archive'] as matched_via, []::integer[] as boundary_years, ['USA'] as matched_region_ids"
    lifecycle = archive_uri(root / "lifecycle.parquet")
    args.append(lifecycle)
    # Published lifecycle groups are sorted by issuance. These are necessary
    # conditions for both active and started, even when validity predates issue.
    prune = ""
    if plan["mode"] != "issued":
        prune = " and product_issued_at <= ? and effective_end > ?"
        args += [plan["hi"], plan["lo"]]
    event_alias, event_join = "l", ""
    if not is_cloud_mode():
        # Earlier local drafts kept these fields in a separate event table.
        import pyarrow.parquet as pq
        if not {"event", "loc_id", "geometry_mode"}.issubset(pq.read_schema(lifecycle).names):
            event_alias, event_join = "e", "join read_parquet(?) e using(event_id)"
            args.append(archive_uri(root / "events_with_zones.parquet"))
    args += bounds
    # Join on native state keys. Only the selected light columns are projected.
    # The spatial subquery comes first so point IDs and requested places bind first.
    prefix = ("with hits as (" + match + "), " if spatial else "with ")
    sql = prefix + f"""
        lifecycle as (
            select * exclude(effective_start), effective_start as validity_start,
                   case when effective_start is not null and product_issued_at < effective_end
                        then greatest(effective_start, product_issued_at) end as effective_start
            from read_parquet(?) where in_map {prune}
        ), selected as (
            select l.event_id, l.warning_id, l.identity_status, l.product_id, {event_alias}.event, l.status,
                   {event_alias}.loc_id, {event_alias}.geometry_mode, l.validity_start, l.effective_start, l.effective_end, l.product_issued_at,
                   l.interval_basis, l.wfo, l.phenomenon_code, l.significance_code, {evidence}
            from lifecycle l {event_join}
            {"join hits m using(event_id)" if spatial else ""}
            where {" and ".join(where)}
        ), filtered as (select * from selected where true"""
    for field, values in plan["equals"].items():
        if field not in FIELDS:
            raise ValueError("Unsupported archive field")
        sql += f' and "{field}" in (select unnest(?))'
        args.append(values)
    sql += ") "
    if plan["metric"] == "event_count":
        sql += """select count(distinct warning_id) as event_count, count(*) as matching_states,
                         count(*) filter(where warning_id is null) as unresolved_states from filtered"""
    else:
        if plan["metric"] == "alerts":
            sql += f""", ranked as (
                select *, count(*) over w as matching_states,
                       row_number() over (partition by coalesce(warning_id,event_id)
                           order by {time_col} desc, product_issued_at desc, event_id) as rn,
                       list_distinct(flatten(list(matched_via) over w)) as reasons,
                       list_distinct(flatten(list(boundary_years) over w)) as years,
                       list_distinct(flatten(list(matched_region_ids) over w)) as regions
                from filtered window w as (partition by coalesce(warning_id,event_id))
            ) select * exclude(rn,reasons,years,regions,matched_via,boundary_years,matched_region_ids),
                list_sort(reasons) as matched_via, list_sort(years) as boundary_years,
                list_sort(regions) as matched_region_ids from ranked where rn=1"""
        else:
            sql += "select * from filtered"
        sql += f" order by {time_col}, event_id limit ? offset ?"
        args += [limit + 1, offset]
    cursor = db.execute(sql, args)
    fields = [field[0] for field in cursor.description]
    return [dict(zip(fields, (value.isoformat() if isinstance(value, datetime) else value for value in row)))
            for row in cursor.fetchall()]


def execute(root: Path, plan, limit, offset):
    if plan["metric"] == "bulletin_text":
        from .nws_bulletins import read_bulletins
        return read_bulletins(root, plan["ids"], offset=plan["offset"])
    with build_guarded_connection() as db:
        db.execute("set timezone='UTC'")
        return search(db, root, plan, limit, offset)


def annotate(payload, plan, filters):
    payload["filters_applied"] = dict(filters)
    warnings = payload["warnings"]
    if plan["metric"] == "bulletin_text":
        from .nws_bulletins import MAX_PRODUCTS, MAX_TEXT_BYTES
        payload["text_limits"] = {"products": MAX_PRODUCTS, "bytes_per_product": MAX_TEXT_BYTES, "offset_unit": "character"}
        return
    payload["filters_applied"].update(time_mode=plan["mode"], spatial_mode=plan["spatial"])
    payload["searched_utc"] = {"start": plan["lo"].isoformat(), "end": plan["hi"].isoformat()}
    if plan["mode"] != "issued":
        warnings.append({"code": "interval_coverage", "message": "Uncertain effective intervals are omitted. Use issued to search by bulletin time."})
    if plan["regions"] and "USA" not in plan["regions"] and plan["lo"].year < 2026:
        warnings.append({"code": "boundary_editions", "message": "Zone links can use modern boundaries. Polygon matches marked fixed_2026 use 2026 counties where the historical edition is unavailable."})
    if plan["metric"] != "event_count":
        payload["status_basis"] = "Source lifecycle code. A later cancellation or expiration can appear on an earlier active interval."
        if plan["regions"] and "USA" not in plan["regions"]:
            payload["location_basis"] = "Use matched_region_ids and matched_via for coverage. The source loc_id can refer to a different area of the same alert."
    if plan["clipped"]:
        warnings.append({"code": "partial_period", "message": "Only the covered part of the requested period was searched."})
    if plan["point"] and plan["spatial"] == "any":
        areas = plan.get("point_areas", [])
        payload["point_areas"] = areas
        payload["location_basis"] = ("Point results include native warning polygons and direct alert targets "
                                     "for verified point areas. A county or forecast zone match alone does not establish "
                                     "polygon coverage at the point. Use spatial_mode='overlap' for polygon matches only. "
                                     "Use matched_via and matched_region_ids for evidence. "
                                     "The boundary_years field describes the archive links. The point_areas field "
                                     "lists the boundary editions used to place the coordinate.")
        if any(area["boundary_basis"] == "current_boundary_comparison" for area in areas):
            warnings.append({"code": "point_current_boundary_comparison",
                             "message": "Some county or forecast zone targets use current boundaries because a "
                                        "dated edition covering the requested period was unavailable. "
                                        "Historical applicability for those targets is uncertain."})
        unavailable = plan.get("unavailable_point_areas", [])
        if unavailable:
            warnings.append({"code": "point_area_unavailable", "area_types": unavailable,
                             "message": "Some county or forecast zone targets could not be resolved. "
                                        "Native warning polygons and resolved targets were still searched."})
    if plan["lo"].year < 2006:
        warnings.append({"code": "early_coverage", "message": "Before late 2005 the archive mainly covers core warnings."})
    if plan["metric"] == "alerts":
        payload["grouping"] = "Latest matching state per warning. Unresolved states stay separate. Use revisions for individual records."
    if plan["metric"] == "event_count" and payload["rows"][0]["unresolved_states"]:
        warnings.append({"code": "unresolved_identity", "message": "Unresolved states are shown separately and excluded from the distinct warning count."})
