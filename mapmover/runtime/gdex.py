"""Bounded monthly ERA5 queries against NSF NCAR GDEX and the shared grid index."""
from datetime import datetime
from functools import lru_cache
import hashlib
import json
import math
import os
from pathlib import Path
import re
import time
from urllib.parse import urlencode

import requests

from mapmover.duckdb_helpers import build_guarded_connection
from mapmover.runtime.grid_requests import Budget, boundary_route, grid_routes, plan_grid
from mapmover.runtime.published_artifacts import read_artifact_bytes, resolve_artifact_path

from .remote_climate import WEIGHTING, describe, handoff_result, page, page_bounds
from .external_reference_adapters import administrative_loc_id_aliases
from .era5_fields import CLOUD_ROUNDOFF, FAMILIES, METRIC, PACK, SOURCE, THREDDS, select
from .provider_limits import ProviderGate, ProviderBusy

ARCHIVE = "era5_land_temperature"
REFERENCE = "https://doi.org/10.5065/P8GT-0R61"
CREDIT = ("Contains modified Copernicus Climate Change Service information. ERA5 by ECMWF, "
          "accessed via NSF NCAR GDEX. Neither the European Commission nor ECMWF is responsible for this use.")
ROOT = "geometry/bridges/remote_packs/gdex"
SHARED = "geometry/bridges/shared_grids"
BASE = (THREDDS + "dodsC/files/d633001/e5.moda.an.sfc/{y}/"
        "e5.moda.an.sfc.128_167_2t.ll025sc.{y}010100_{y}120100.nc")
BUDGET = Budget(per_request=20_000, requests=8, total=50_000)
MAX_PLACES = 100
_GATE = ProviderGate(2.5)
CDS = "https://cds.climate.copernicus.eu/datasets/"
DAILY = CDS + "derived-era5-single-levels-daily-statistics"
PROVIDER_GUIDES = {
    "hourly": dict(url=CDS + "reanalysis-era5-single-levels",
                   message="Select 2m temperature, UTC hours, dates and a geographic subset. Convert kelvin to °C by subtracting 273.15."),
    "daily": dict(url=DAILY, message="Select 2m temperature, daily mean, UTC and hourly sampling. Choose dates and area."),
    "monthly": dict(url=CDS + "reanalysis-era5-single-levels-monthly-means",
                    message="Select monthly averaged reanalysis, 2m temperature, years, months and area."),
}


def handoff(payload, cadence, **fields):
    source, fields_by_id = select(payload)
    guide = PROVIDER_GUIDES[cadence].copy()
    if list(fields_by_id) != [METRIC]:
        guide["message"] = ("Check the provider's available variables and aggregation for " +
                            ", ".join(field.name for field in fields_by_id.values()) + ".")
        guide["metrics"] = list(fields_by_id)
    if "direct_years" in fields:
        start, end = fields["direct_years"]
        reason = f"Direct ERA5 retrieval covers {start} through {end}."
    else:
        reason = "Direct ERA5 retrieval supplies monthly data only."
    guide["message"] = f"{reason} For this selection use the Copernicus Climate Data Store. {guide['message']}"
    result = dict(request_id=payload.get("request_id"), pack_id=PACK, source_id=source, access_mode="remote",
                query_mode="remote_handoff", rows=[], row_count=0, truncated=False,
                requested_cadence=cadence, next_step=dict(action="subset_at_source", **guide),
                guidance=dict(action="subset_at_source", **guide), **fields)
    result["next_step"]["selection"] = payload.get("filters")
    return handoff_result(result, payload, example("2020-01", source, next(iter(fields_by_id))))


def example(year=2020, source=SOURCE, metric=METRIC):
    return dict(pack_id=PACK, source_id=source, metrics=[metric], limit=12,
                filters=dict(region_ids=["AND"], time={"value": year}))


class Unavailable(RuntimeError):
    pass


class RateLimited(ProviderBusy):
    pass


class ProviderFailure(Unavailable):
    def __init__(self, reason, status=None):
        self.reason = reason
        self.status = status
        super().__init__(reason)


def check(ok):
    if not ok:
        raise Unavailable("Unexpected index or upstream response")


def document(root, key, pin=None):
    raw = (Path(root) / key).read_bytes() if root else read_artifact_bytes(key)
    check(not pin or hashlib.sha256(raw).hexdigest() == pin)
    return json.loads(raw)


@lru_cache(maxsize=2)
def selection(root, epoch):
    index = document(root, ROOT + "/index.json")
    check(index["pack_id"] == PACK and index["dataset"] == "d633001")
    pin = index["source_sha256"]
    check(re.fullmatch("[0-9a-f]{64}", pin))
    sources = document(root, f"{ROOT}/sources/{pin}.json", pin)
    collection = index.get("shared_collection_sha256")
    if collection is not None:
        check(isinstance(collection, str) and re.fullmatch("[0-9a-f]{64}", collection))
    bridge_key = f"{SHARED}/collections/{collection}/index.json" if collection else f"{SHARED}/index.json"
    shared_pin = index["shared_sha256"]
    check(re.fullmatch("[0-9a-f]{64}", shared_pin))
    bridge = document(root, bridge_key, shared_pin)
    grid = bridge["bindings"]["0.25deg-centered"]["grid_sha256"]
    years = [s["year"] for s in sources]
    check(years and years == list(range(years[0], years[-1]+1)) and all(s["grid"] == grid for s in sources))
    selected = grid_routes(bridge, "0.25deg-centered", {"GLOBAL", "MARINE", "CAN", "USA"})
    routes = {key: entry[0] for key, entry in selected.items()}
    check({("GLOBAL", None), ("MARINE", None)} <= routes.keys())
    check(all((type(year) is int) if scope in ("CAN", "USA") else year is None
              for scope, year in routes))
    geometries = [geo for _, geo in selected.values()]
    return years, routes, geometries


def active():
    return selection(os.getenv("GDEX_INDEX_ROOT"), int(time.monotonic() // 300))


def add_remote_catalog(catalog):
    try:
        years, _, geos = active()
    except Exception:
        # A missing remote selection must not affect installed packs.
        return catalog
    if any(p["pack_id"] == PACK for p in catalog["packs"]):
        return catalog
    title = "ERA5 \u2014 Remote Climate Data"
    sample = example(2020 if 2020 in years else years[-1])
    spines = [dict(scope=g["scope"], geometry_release=g["version"], boundary_year=g["source_year"],
                   family_id="water_body" if g["scope"] == "MARINE" else "administrative",
                   admin_levels=list(range({"GLOBAL": 3, "CAN": 4, "USA": 4, "MARINE": 6}[g["scope"]]))) for g in geos]
    citation = dict(text=CREDIT, url=REFERENCE)
    record = dict(pack_id=PACK, pack_name=title, pack_version="1.1.0", access_mode="remote",
                  dataset="ERA5", publisher="ECMWF", subcategory="climate",
                  provider="NSF NCAR GDEX",
                  product_policy={"pricing": "free", "query_profile": "standard_data"},
                  description=f"Monthly temperature, precipitation, wind, atmosphere, radiation, land and water, "
                              f"{years[0]} to {years[-1]}. For 2 m temperature use {SOURCE} and {METRIC} (°C). "
                              "A year returns monthly rows.",
                  downloadable_available=False, source_url=REFERENCE, citation=citation, attribution_text=CREDIT,
                  license="CC BY 4.0", material_policy=dict(citation=citation, attribution=dict(text=CREDIT),
                      license=dict(name="CC BY 4.0", url="https://creativecommons.org/licenses/by/4.0/"),
                      hosted_access=dict(publication_ready=True)),
                  scope="global", scopes=sorted({g["scope"] if g["scope"] != "GLOBAL" else "global" for g in geos}), geographic_levels=[0, 1, 2, 3, 4, 5],
                  geographic_coverage=dict(type="global", basis="crosswalk", indexed_spines=spines),
                  catalog_surfaces=["api", "mcp"], grid_resolution="0.25 degree",
                  quick_start={"first_query_template": sample, "important_rules": [
                      "Select up to 100 places in one scope and edition. A year returns monthly rows, ordered by month then place.",
                      "Country boundaries default to the latest indexed edition. Choose an exact indexed "
                      "boundary_year from get_pack. The observation year is separate. Omit it for GLOBAL or MARINE IDs.",
                      "Up to 8 requests, 20,000 values each and 50,000 total. Larger queries get a source link."]},
                  temporal_coverage=dict(start=f"{years[0]}-01", end=f"{years[-1]}-12", granularity="monthly"),
                  remote_access=dict(cadences=["monthly"], direct_values=BUDGET.total, direct_requests=BUDGET.requests,
                                     values_per_request=BUDGET.per_request, max_places=MAX_PLACES, loc_id_coverage=spines,
                                     provider_guides=PROVIDER_GUIDES,
                                     summary="Up to 100 places in one scope and boundary edition. Use YYYY-MM or YYYY for monthly rows."))
    if any(p.get("pack_id") == "era5_climate_archive" for p in catalog["packs"]):
        record["remote_access"]["archive"] = dict(
            pack_id="era5_climate_archive", tool="get_pack", arguments={"pack_id":"era5_climate_archive"},
            summary="For fast monthly summaries on fixed GLOBAL Admin 0-2, call get_pack with pack_id "
                    "era5_climate_archive. Use gdex_era5_monthly for indexed Canadian subdivisions and US tracts "
                    "(Admin 3) on the same 0.25 degree grid. Check available editions and years. "
                    "Water fluxes there are monthly totals, while the remote bridge returns daily equivalents.")
    elif any(p.get("pack_id") == ARCHIVE for p in catalog["packs"]):
        record["remote_access"]["archive"] = dict(
            pack_id=ARCHIVE, tool="get_pack", arguments={"pack_id": ARCHIVE},
            summary="Country series for 1940–2025, including anomalies and 1991–2020 normals. "
                    "Legacy ERA5 uses land-fraction weighting on a 2 degree grid. Remote ERA5 includes water "
                    "at 0.25 degrees. Keep these series separate.")
        record["quick_start"]["important_rules"].insert(2,
            f"For historical country series, normals or anomalies, call get_pack with pack_id {ARCHIVE}.")
    record["quick_start"]["important_rules"].append(
        "Select metrics from one source. Rates use monthly mean daily equivalents. Each variable needs its own file.")
    record["remote_access"]["sources"] = {
        key: dict(name=label, grid_resolution=record["grid_resolution"], max_metrics=len(fields),
                  temporal_coverage=record["temporal_coverage"], metrics={mid: field.metadata() for mid, field in fields.items()})
        for key, (label, fields) in FAMILIES.items()
    }
    record["remote_access"]["index_release"] = "monthly_20261216"
    record["metric_ids"] = [key for _, fields in FAMILIES.values() for key in fields]
    record["related_packs"] = [p["pack_id"] for p in catalog["packs"]
                               if p["pack_id"] in (ARCHIVE, "era5_climate_archive")]
    describe(record, tags=["climate", "reanalysis", *[label for label, _ in FAMILIES.values()]],
             related="nasa_power", release=f"ECMWF ERA5 monthly means, GDEX d633001, {years[0]}-{years[-1]}",
             checked="2026-12-17", max_regions=MAX_PLACES, max_months=12,
             max_metrics=max(len(fields) for _, fields in FAMILIES.values()),
             order="month then requested place", per_request=BUDGET.per_request, aliases=True,
             temporal="UTC monthly means. Water fluxes are daily equivalents, not monthly totals.",
             narrow="Hourly, daily, unindexed years or excess work return source guidance. "
                    "Choose one indexed place, one metric and one month in a verified year.")
    record["remote_access"]["geographic_binding"] = (
        "Prefer direct IDs. Only GLOBAL can use a verified one-to-one alias within its index. "
        "Country editions and MARINE require exact IDs. Returned rows retain the requested ID.")
    record["remote_access"]["last_indexed_month"] = record["temporal_coverage"]["end"]
    packs = catalog["packs"] + [dict(record, source_ids=list(FAMILIES), source_count=len(FAMILIES),
                                     metric_count=sum(len(fields) for _, fields in FAMILIES.values()))]
    sources = list(catalog["sources"])
    for key, (label, fields) in FAMILIES.items():
        description = "; ".join(f.name for f in fields.values()) + "."
        access = dict(record["remote_access"], max_metrics=len(fields),
                      limits=dict(record["remote_access"]["limits"], max_metrics=len(fields)))
        query_example = example(sample["filters"]["time"]["value"], key, next(iter(fields)))
        sources.append(dict(record, source_id=key, metric_ids=list(fields), remote_access=access,
                            source_count=1, metric_count=len(fields),
                            example_queries=[query_example], quick_start=dict(record["quick_start"], first_query_template=query_example), source_name="ERA5 " + label, time_granularity="monthly",
                            description=description, llm_summary=description,
                            metrics={mid: field.metadata() for mid, field in fields.items()}))
    return dict(catalog, packs=packs, sources=sources, total_packs=len(packs), total_sources=len(sources))


def weights(pin, loc):
    return weights_many(pin, [loc])[loc]


def weights_many(pin, places):
    key = f"{SHARED}/objects/{pin}.parquet"
    root = os.getenv("GDEX_INDEX_ROOT")
    path = Path(root) / key if root else resolve_artifact_path(key, max_bytes=96 * 1024**2)
    check(path is not None)
    with path.open("rb") as f:
        check(hashlib.file_digest(f, "sha256").hexdigest() == pin)
    with build_guarded_connection(configure_cloud=False) as db:
        rows = db.execute("SELECT loc_id, grid_row, grid_col, shape_fraction FROM read_parquet(?) "
                          "WHERE loc_id IN (SELECT unnest(?))", [str(path), places]).fetchall()
    groups = {loc: {} for loc in places}
    for loc, row, col, weight in rows:
        groups[loc][720-row, (col+720) % 1440] = weight
    check(sum(map(len, groups.values())) == len(rows))
    for cells in groups.values():
        if cells:
            check(abs(math.fsum(cells.values())-1) < 1e-8)
    return groups


def resolve_weights(pin, places, geometry):
    groups = {places[0]: weights(pin, places[0])} if len(places) == 1 else weights_many(pin, places)
    missing = [place for place in places if not groups[place]]
    translated = {}
    # Only the GLOBAL partition permits verified administrative aliases.
    if missing and geometry["scope"] == "GLOBAL":
        aliases = administrative_loc_id_aliases(missing)
        targets = sorted(set(aliases.values()) - set(groups))
        alternatives = weights_many(pin, targets) if targets else {}
        for loc in missing:
            target = aliases.get(loc)
            cells = groups.get(target) or alternatives.get(target)
            if cells:
                groups[loc] = cells
                translated[loc] = target
    for loc in places:
        if not groups[loc]:
            raise ValueError(f"No indexed boundary for {loc} on this edition. Check the crosswalk or choose an indexed loc_id.")
    return groups, translated


def decode(text, year, months, box, field=None):
    field = field or FAMILIES[SOURCE][1][METRIC]
    var = re.escape(field.variable)
    check(re.search(r"^" + var + r"\." + var + r"\[", text, re.M))
    top, bottom, left, right = box
    def axis(name, expected):
        found = re.findall(r"^" + var + r"\." + name + r"\[(\d+)\]\s*\n([^\n]+)", text, re.M)
        check(len(found) == 1 and int(found[0][0]) == len(expected))
        check(list(map(float, found[0][1].split(","))) == expected)
    axis("latitude", [90-r/4 for r in range(top, bottom+1)])
    axis("longitude", [c/4 for c in range(left, right+1)])
    axis("time", [(datetime(year, m, 1)-datetime(1900, 1, 1)).days*24 for m in months])
    data = re.findall(r"^\[(\d+)\]\[(\d+)\], (.*)$", text, re.M)
    height = bottom-top+1
    check(len(data) == height*len(months))
    for i, (m, r, line) in enumerate(data):
        check((int(m), int(r)) == divmod(i, height))
        values = list(map(float, line.split(",")))
        check(len(values) == right-left+1)
        for col, value in enumerate(values, left):
            if field.variable == "TCC" and -CLOUD_ROUNDOFF <= value <= 1+CLOUD_ROUNDOFF:
                value = min(1, max(0, value))
            if field.variable == "SWVL1" and math.isfinite(value) and not 0 <= value <= 1:
                continue
            check(field.low <= value <= field.high or value == 9.999e20)
            if value != 9.999e20:
                yield months[int(m)], top+int(r), col, value


@lru_cache(maxsize=16)
def fetch(url):
    try:
        with _GATE.slot(), requests.get(url, stream=True, timeout=(4, 12), allow_redirects=False) as response:
            if response.status_code == 429:
                raise RateLimited(_GATE.cooldown(response.headers.get("Retry-After")))
            if response.status_code != 200:
                raise ProviderFailure("upstream_http", response.status_code)
            body = bytearray()
            for chunk in response.iter_content(65536):
                body.extend(chunk)
                if len(body) > 1_500_000:
                    raise ProviderFailure("response_too_large")
            return body.decode("ascii")
    except requests.Timeout as exc:
        raise ProviderFailure("upstream_timeout") from exc
    except requests.exceptions.SSLError as exc:
        raise ProviderFailure("upstream_tls") from exc
    except requests.RequestException as exc:
        raise ProviderFailure("upstream_connection") from exc
    except UnicodeError as exc:
        raise ProviderFailure("invalid_response") from exc


def binding(loc, boundary=None):
    years, routes, geos = active()
    scope, boundary = boundary_route(routes, loc, boundary)
    geom = next(g for g in geos if g["scope"] == scope and g["source_year"] == boundary)
    return years, routes[scope, boundary], geom


def crosswalk_url(loc, boundary, offset=0, limit=1000):
    params = dict(loc_id=loc, offset=offset, limit=limit)
    if boundary is not None:
        params["boundary_year"] = boundary
    return f"https://app.daedalmap.com/api/v1/packs/{PACK}/crosswalk?" + urlencode(params)


def crosswalk(loc, boundary, offset, limit):
    loc = loc.strip().upper()
    _, pin, geom = binding(loc, boundary)
    groups, translated = resolve_weights(pin, [loc], geom)
    cells = groups[loc]
    page = sorted(cells)[offset:offset+limit]
    return dict(pack_id=PACK, loc_id=loc, indexed_loc_id=translated.get(loc, loc), geometry=geom, weights_sha256=pin,
                offset=offset, grid_resolution="0.25 degree", index_order="GDEX north to south, 0 to 359.75 east",
                weight_definition="Fraction of boundary area in each midpoint cell, including water.",
                cells=[dict(grid_row=r, grid_col=c, latitude=90-r/4, longitude=c/4,
                            area_weight=cells[r,c]) for r,c in page],
                next_url=crosswalk_url(loc, geom["source_year"], offset+limit, limit)
                if offset+limit < len(cells) else None)


def query(payload, *, plan_only=False):
    filters = payload.get("filters")
    if not isinstance(filters, dict) or set(filters) - {"region_ids", "time", "boundary_year"}:
        raise ValueError("Use filters.region_ids, time and optional boundary_year.")
    if "boundary_year" in filters and type(filters["boundary_year"]) is not int:
        raise ValueError("Supply boundary_year as an integer.")
    ids, period = filters.get("region_ids"), filters.get("time")
    if (not isinstance(ids, list) or not 1 <= len(ids) <= MAX_PLACES
            or not all(isinstance(i, str) and 0 < len(i.strip()) <= 150 for i in ids)):
        raise ValueError(f"Supply 1 to {MAX_PLACES} indexed loc_ids.")
    places = [i.strip().upper() for i in ids]
    if len(set(places)) != len(places):
        raise ValueError("Supply unique loc_ids.")
    source, fields = select(payload)
    offset, limit = page_bounds(payload)
    if payload.get("sort"):
        raise ValueError("ERA5 rows are ordered by month then requested location. Omit sort.")
    cadence = period.get("granularity", "monthly") if isinstance(period, dict) else "monthly"
    if cadence in ("hourly", "daily", "timestamp"):
        active()
        return handoff(payload, "hourly" if cadence == "timestamp" else cadence)
    if cadence not in ("monthly", "yearly"):
        raise ValueError("Use monthly rows or request hourly or daily source guidance.")
    if isinstance(period, dict) and period.get("fallback") == "previous":
        raise ValueError("GDEX retrieves the selected months only. Use exact or select an earlier month explicitly.")
    if isinstance(period, dict) and period.get("fallback") == "exact":
        period = {k: v for k, v in period.items() if k != "fallback"}
    if not isinstance(period, dict) or set(period) - {"value", "granularity"} or not re.fullmatch(
            r"\d{4}(-(0[1-9]|1[0-2]))?", str(period.get("value"))):
        raise ValueError("Use time.value YYYY or YYYY-MM for monthly rows.")
    stamp = str(period["value"])
    year = int(stamp[:4])
    months = [int(stamp[5:])] if len(stamp) > 4 else list(range(1, 13))
    loc = places[0]
    years, pin, geometry = binding(loc, filters.get("boundary_year"))
    if any(binding(item, filters.get("boundary_year"))[2] != geometry for item in places[1:]):
        raise ValueError("Use a single geographic scope and boundary edition per request.")
    if year not in years:
        if 1940 <= year <= datetime.now().year:
            return handoff(payload, "monthly", direct_years=[years[0], years[-1]])
        raise ValueError(f"Use a verified year from {years[0]} through {years[-1]}.")
    groups, translated = resolve_weights(pin, places, geometry)
    cells = set().union(*groups.values())
    # Avoid spending a second provider call on small reductions in padding.
    count = len(fields)
    budget = Budget(per_request=BUDGET.per_request, requests=max(1, BUDGET.requests // count),
                    total=max(1, BUDGET.total // count))
    plan = plan_grid(cells, budget, values_per_cell=len(months),
                     min_saving=max(64, min(10_000, 2 * len(cells) * len(months))))
    links = {item: crosswalk_url(item, geometry["source_year"]) for item in places}
    files = {key: dict(variable=f.variable, url=f.url(year)+".html") for key, f in fields.items()}
    result = dict(request_id=payload.get("request_id"), pack_id=PACK, source_id=source, access_mode="remote",
                  crosswalks=links, filters_applied=filters, rows=[], row_count=0, truncated=False,
                  provenance=dict(provider="NSF NCAR GDEX", citation=CREDIT, citation_url=REFERENCE,
                                  units={key: f.unit for key, f in fields.items()}, source_files=files,
                                  time_standard="UTC", geometry=geometry, weights_sha256=pin,
                                  aggregation="Area-weighted midpoint cells including water", cells=len(cells)))
    result["provenance"].update(source_dataset="ECMWF ERA5 monthly means", source_release="GDEX d633001",
                                grid_resolution="0.25 degree", spatial_aggregation=WEIGHTING,
                                temporal_aggregation="UTC monthly means, water fluxes expressed per day",
                                geometry_release=geometry.get("version"), boundary_year=geometry["source_year"],
                                last_indexed_month=f"{years[-1]}-12", license="CC BY 4.0")
    if translated:
        result["region_id_bindings"] = translated
    if len(places) == 1:
        result["crosswalk_url"] = links[loc]
    result["provenance"].update(planned_requests=len(plan.boxes)*count, upstream_values=plan.values*count,
                                largest_request=plan.largest, cells_by_place={k: len(v) for k,v in groups.items()})
    if not plan.fits or len(plan.boxes) * count > BUDGET.requests or plan.values * count > BUDGET.total:
        first = next(iter(files.values()))
        result = dict(result, query_mode="remote_handoff", upstream_values=plan.values*count,
                    next_step=dict(action="subset_at_source", **first, files=files, selection=filters,
                                   value_limit=BUDGET.total, request_limit=BUDGET.requests, crosswalks=links,
                                   per_request_value_limit=BUDGET.per_request,
                                   **({"crosswalk_url": links[loc]} if len(places) == 1 else {})),
                    guidance=dict(action="subset_at_source", url=first["url"],
                                  message=f"The GDEX plan exceeds direct limits ({BUDGET.requests} requests, "
                                          f"{BUDGET.per_request:,} values per request, {BUDGET.total:,} total). "
                                          "Open next_step.files at GDEX, subset each variable by month and grid cells, "
                                          "then apply next_step.crosswalks for area-weighted means. "
                                          "For direct retrieval try one metric, one month and a smaller place."))
        return handoff_result(result, payload, example(stamp[:4]+"-01", source, next(iter(fields))))
    if plan_only:
        return dict(result, query_mode="remote_fetch", plan_only=True)
    observations = {}
    deadline = time.monotonic() + 32
    for key, field in fields.items():
        observations[key] = {m: {} for m in months}
        for box in plan.boxes:
            if time.monotonic() >= deadline:
                raise ProviderFailure("query_deadline")
            t, b, l, r = box
            url = field.url(year) + f".ascii?{field.variable}[{months[0]-1}:{months[-1]-1}][{t}:{b}][{l}:{r}]"
            body = fetch(url)
            try:
                for m, row, col, value in decode(body, year, months, box, field):
                    if (row, col) in cells:
                        observations[key][m][row, col] = value
            except (ValueError, Unavailable) as exc:
                fetch.cache_clear()
                raise ProviderFailure("invalid_response") from exc
    for month in months:
        label = f"{year}-{month:02}"
        for item, overlaps in groups.items():
            record = dict(loc_id=item, time=label, timestamp=label+"-01", valid_area_fraction={})
            for key, field in fields.items():
                values = observations[key][month]
                coverage = math.fsum(w for k, w in overlaps.items() if k in values)
                mean = math.fsum(values[k]*w for k,w in overlaps.items() if k in values) / coverage if coverage else None
                record[key] = mean * field.scale + field.offset if mean is not None else None
                record["valid_area_fraction"][key] = round(coverage, 9)
            result["rows"].append(record)
    if any(v < 1 for row in result["rows"] for v in row["valid_area_fraction"].values()):
        result["warnings"] = [dict(code="partial_coverage", message="Only valid cells contribute to each mean.")]
    result["provenance"]["verified_on"] = datetime.now().date().isoformat()
    if cadence == "yearly":
        result.setdefault("warnings", []).append(dict(
            code="monthly_rows", message="ERA5 returns monthly rows even when yearly is requested. "
            "Check the metric units before combining months."))
    return page(result, result["rows"], offset, limit)
