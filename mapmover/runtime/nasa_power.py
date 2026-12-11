"""NASA POWER catalog entries and first-release monthly grid retrieval."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from math import ceil, floor, isfinite
import os
from pathlib import Path
from urllib.parse import urlencode

import duckdb
import requests


BASE = "https://power.larc.nasa.gov"
DIRECT_VALUES = 10_000


class PowerUnavailable(Exception):
    def __init__(self, status: str, url: str, upstream_status: int | None = None):
        super().__init__(status)
        self.status = status
        self.url = url
        self.upstream_status = upstream_status


@dataclass(frozen=True)
class PowerPack:
    title: str
    grid: str
    dy: float
    dx: float
    lat0: float
    lon0: float
    community: str
    crosswalk: str
    metrics: tuple[tuple[str, str, str, str, str], ...]


PACKS = {
    "nasa_power_solar_radiation": PowerPack(
        "NASA POWER Solar & Radiation", "1° × 1°", 1, 1, -89.5, -179.5, "RE",
        "global_1deg_global_detail_1_1_0.parquet", (
            ("ALLSKY_SFC_SW_DWN", "Global horizontal irradiance", "kWh/m²/day", "1984-01", "2026-08"),
            ("ALLSKY_SFC_SW_DNI", "Direct normal irradiance", "kWh/m²/day", "2001-01", "2026-08"),
            ("ALLSKY_SFC_SW_DIFF", "Diffuse horizontal irradiance", "kWh/m²/day", "1984-01", "2026-08"),
            ("ALLSKY_SFC_LW_DWN", "Downward longwave radiation", "kWh/m²/day", "1988-01", "2026-08"),
        ),
    ),
    "nasa_power_meteorology": PowerPack(
        "NASA POWER Meteorology", "0.5° latitude × 0.625° longitude", .5, .625, -90, -180, "RE",
        "global_1_2_0_admin0_2_merra2_validated.parquet", (
            ("T2M", "Air temperature at 2 m", "°C", "1981-01", "2026-10"),
            ("RH2M", "Relative humidity at 2 m", "%", "1981-01", "2026-10"),
            ("WS10M", "Wind speed at 10 m", "m/s", "1981-01", "2026-10"),
            ("PS", "Surface pressure", "kPa", "1981-01", "2026-10"),
            ("PRECTOTCORR", "Corrected modeled precipitation", "mm/day", "1981-01", "2026-10"),
        ),
    ),
    "nasa_power_imerg_precipitation": PowerPack(
        "NASA POWER Precipitation (IMERG)", "0.1° × 0.1°", .1, .1, -89.95, -179.95, "HY",
        "global_1_2_0_admin0_2_imerg_validated.parquet", (
            ("IMERG_PRECTOT", "Satellite-derived precipitation rate", "mm/day", "1998-06", "2026-11"),
        ),
    ),
}


def configured_pack(pack_id: str) -> tuple[PowerPack, Path] | None:
    root = os.environ.get("NASA_POWER_CROSSWALK_ROOT")
    pack = PACKS.get(pack_id)
    if pack is None or not root:
        return None
    crosswalk = Path(root) / pack.crosswalk
    return (pack, crosswalk) if crosswalk.is_file() else None


def add_remote_catalog(catalog: dict) -> dict:
    """Admit only remote packs with a configured grid-to-place crosswalk."""
    packs = list(catalog.get("packs") or [])
    sources = list(catalog.get("sources") or [])
    existing = {pack.get("pack_id") for pack in packs}
    for pack_id, pack in PACKS.items():
        configured = configured_pack(pack_id)
        if pack_id in existing or configured is None:
            continue
        variants = {code: {"name": name, "units": units, "start": start, "last_verified": end}
                    for code, name, units, start, end in pack.metrics}
        source_id = pack_id + "_monthly"
        coverage = {"type": "global", "levels": [0, 1, 2]}
        spines = [{"scope": "global", "admin_levels": [0, 1, 2]}]
        if pack_id == "nasa_power_solar_radiation" and (configured[1].parent / "usa_1_4_0_admin0_3_grid1deg.parquet").is_file():
            spines.append({"scope": "USA", "admin_levels": [0, 1, 2, 3]})
        record = {
            "pack_id": pack_id, "pack_name": pack.title, "description": f"{pack.title} on NASA's {pack.grid} grid.",
            "access_mode": "remote", "provider": "NASA POWER", "grid_resolution": pack.grid,
            "source_url": BASE, "scope": "global", "scopes": ["global"], "geographic_coverage": coverage,
            "geographic_levels": [0, 1, 2], "catalog_surfaces": ["api", "mcp"],
            "temporal_coverage": {"start": min(m[3] for m in pack.metrics), "granularity": "monthly"},
            "remote_access": {"cadences": ["monthly", "yearly"], "community": pack.community, "time_standard": "UTC",
                              "direct_values": DIRECT_VALUES, "metric_coverage_checked": "2026-12-10",
                              "loc_id_coverage": spines, "metrics": variants},
        }
        packs.append({**record, "source_ids": [source_id], "source_count": 1})
        sources.append({**record, "source_id": source_id, "source_name": pack.title, "time_granularity": "monthly",
                        "metrics": {code: details["name"] for code, details in variants.items()}})
    return {**catalog, "packs": packs, "sources": sources, "total_packs": len(packs), "total_sources": len(sources)}


def _read_weights(path: Path, regions: list[str]) -> dict:
    with duckdb.connect() as db:
        rows = db.execute(
            "SELECT loc_id, grid_row, grid_col, shape_fraction FROM read_parquet(?) WHERE loc_id IN (SELECT unnest(?))",
            [str(path), regions],
        ).fetchall()
        # The USA supplement provides tracts. Use the Global spine whenever a
        # place already exists there so boundary families never get mixed.
        missing = set(regions) - {row[0] for row in rows}
        usa = path.parent / "usa_1_4_0_admin0_3_grid1deg.parquet"
        if path.name == PACKS["nasa_power_solar_radiation"].crosswalk and missing and usa.is_file():
            rows.extend(db.execute(
                "SELECT loc_id, grid_row, grid_col, shape_fraction FROM read_parquet(?) WHERE loc_id IN (SELECT unnest(?))",
                [str(usa), sorted(missing)],
            ).fetchall())
    weights = defaultdict(dict)
    for region, row, col, fraction in rows:
        if fraction > 0:
            weights[region][(row, col)] = fraction
    if set(weights) != set(regions):
        missing_ids = ", ".join(sorted(set(regions) - weights.keys()))
        raise ValueError(f"These loc_ids are outside this pack's configured crosswalk: {missing_ids}. See get_pack for indexed spines.")
    return weights


def _date_bound(value, *, end=False):
    if type(value) is int:
        return date(value, 12 if end else 1, 31 if end else 1)
    return date.fromisoformat(value)


def _axis(indices, origin, step, extent):
    low = origin + min(indices) * step - step / 2
    high = origin + max(indices) * step + step / 2
    span = max(ceil(2 / step) * step, high - low)
    low = max(-extent, min(low, extent - span))
    return round(low, 6), round(low + span, 6)


def _request(pack, cells, metrics, start, end):
    params = {"community": pack.community, "format": "JSON", "time-standard": "UTC",
              "start": start.year, "end": end.year, "parameters": ",".join(metrics)}
    if len(cells) == 1:
        row, col = next(iter(cells))
        params.update(latitude=round(pack.lat0 + row * pack.dy, 6), longitude=round(pack.lon0 + col * pack.dx, 6))
        route, count = "point", 1
    else:
        ys, xs = zip(*cells)
        y0, y1 = _axis(ys, pack.lat0, pack.dy, 90)
        x0, x1 = _axis(xs, pack.lon0, pack.dx, 180)
        if y1 - y0 > 10.000001 or x1 - x0 > 10.000001 or len(metrics) != 1:
            return None
        params.update({"latitude-min": y0, "latitude-max": y1, "longitude-min": x0, "longitude-max": x1})
        route = "regional"
        count = round((y1 - y0) / pack.dy) * round((x1 - x0) / pack.dx)
    url = f"{BASE}/api/temporal/monthly/{route}?{urlencode(params)}"
    return {"url": url, "provider_cells": count, "estimated_values": count * len(metrics) * 13 * (end.year - start.year + 1)}


def _requests(pack, cells, metrics, start, end):
    single = _request(pack, cells, metrics, start, end)
    if single:
        return [single]
    dy, dx = floor(10 / pack.dy), floor(10 / pack.dx)
    tiles = defaultdict(set)
    for row, col in cells:
        tiles[row // dy, col // dx].add((row, col))
    return [_request(pack, group, [metric], start, end)
            for _, group in sorted(tiles.items()) for metric in metrics]


def _fetch(plan, pack, wanted_cells):
    url = plan["url"]
    try:
        response = requests.get(url, timeout=(4, 18), allow_redirects=False)
    except requests.RequestException as exc:
        raise PowerUnavailable("api_down", url) from exc
    if response.status_code != 200:
        if response.status_code == 429:
            status = "api_rate_limited"
        elif response.status_code >= 500:
            status = "api_down"
        else:
            status = "api_rejected_query"
        raise PowerUnavailable(status, url, response.status_code)
    try:
        body = response.json()
        features = body.get("features", [body])
        values = {}
        for feature in features:
            lon, lat, *_ = feature["geometry"]["coordinates"]
            cell = (round((lat - pack.lat0) / pack.dy), round((lon - pack.lon0) / pack.dx))
            if cell in wanted_cells:
                parameters = feature["properties"]["parameter"]
                if not isinstance(parameters, dict) or not all(isinstance(series, dict) for series in parameters.values()):
                    raise ValueError("Invalid provider parameters")
                values[cell] = parameters
        header = body.get("header") or {}
        fill = header.get("fill_value", -999)
        sources = header.get("sources") or []
    except (AttributeError, KeyError, TypeError, ValueError) as exc:
        raise PowerUnavailable("invalid_api_response", url, 200) from exc
    if not values:
        raise PowerUnavailable("invalid_api_response", url, 200)
    return values, fill, sources


def query_remote(pack_id: str, config, payload: dict) -> dict:
    pack, path = config
    source_id = pack_id + "_monthly"
    if set(payload) - {"request_id", "pack_id", "source_id", "metrics", "filters", "limit", "output", "sort"}:
        raise ValueError("POWER supports metric selection, region and time filters, and a row limit.")
    metrics = payload.get("metrics")
    if not isinstance(metrics, list) or not metrics or any(not isinstance(m, str) for m in metrics):
        raise ValueError("Select one or more exact metric IDs from get_pack.")
    definitions = {m[0]: m for m in pack.metrics}
    if not set(metrics) <= definitions.keys() or len(set(metrics)) != len(metrics):
        raise ValueError("Select distinct published metric IDs from get_pack.")
    if payload.get("source_id", source_id) != source_id:
        raise ValueError("The selected source does not belong to this remote pack.")
    filters = payload.get("filters")
    if not isinstance(filters, dict) or set(filters) - {"region_ids", "time"} or payload.get("sort"):
        raise ValueError("POWER supports region_ids and time filters in this release.")
    regions = filters.get("region_ids")
    if not isinstance(regions, list) or not 1 <= len(regions) <= 50 or not all(isinstance(r, str) and 0 < len(r) <= 150 for r in regions):
        raise ValueError("Select 1 to 50 canonical loc_ids in filters.region_ids.")
    regions = list(dict.fromkeys(regions))
    time = filters.get("time")
    if not isinstance(time, dict) or set(time) - {"value", "start", "end", "granularity"}:
        raise ValueError("Supply a bounded filters.time range or value.")
    grain = time.get("granularity", "monthly")
    if grain not in ("monthly", "yearly"):
        raise ValueError("This source supports monthly and yearly values.")
    try:
        start = _date_bound(time.get("value", time.get("start")))
        end = _date_bound(time.get("value", time.get("end")), end=True)
    except (ValueError, TypeError) as exc:
        raise ValueError("Use integer years or ISO dates for both time bounds.") from exc
    if start > end or end > date(date.today().year, 12, 31) or start.year < 1981:
        raise ValueError("Use an ordered historical range between 1981 and the current year.")
    if grain == "yearly" and ((start.month, start.day) != (1, 1) or (end.month, end.day) != (12, 31)):
        raise ValueError("Yearly POWER values require complete calendar years.")
    if end.strftime("%Y-%m") < min(definitions[m][3] for m in metrics):
        raise ValueError("The time range precedes the selected metrics' verified coverage.")
    limit = payload.get("limit", 100)
    if type(limit) is not int or not 1 <= limit <= 500:
        raise ValueError("limit must be an integer from 1 to 500.")
    weights = _read_weights(path, regions)
    cells = set().union(*(set(w) for w in weights.values()))
    plans = _requests(pack, cells, metrics, start, end)
    result = {"request_id": payload.get("request_id"), "pack_id": pack_id, "source_id": source_id,
              "rows": [], "row_count": 0, "filters_applied": filters,
              "provenance": {"provider": "NASA POWER", "grid_resolution": pack.grid, "time_standard": "UTC",
                             "aggregation": "area-weighted mean", "units": {m: definitions[m][2] for m in metrics}}}
    if len(plans) != 1 or plans[0]["estimated_values"] > DIRECT_VALUES:
        result.update(query_mode="remote_handoff", next_step={
            "action": "open_source_query" if len(plans) == 1 else "run_source_queries",
            "url": plans[0]["url"] if len(plans) == 1 else BASE,
            "plan": {"request_count": len(plans), "target_cells": len(cells), "requests": plans,
                     "note": "Regional results include padding cells. Apply the selected loc_id crosswalk before aggregating."},
        })
        return result

    values, fill, sources = _fetch(plans[0], pack, cells)
    result["provenance"].update(source_tags=sources, source_request=plans[0]["url"])
    lower, upper = start.strftime("%Y%m"), end.strftime("%Y%m")
    output = []
    for region, overlaps in weights.items():
        totals = defaultdict(dict)
        for cell, weight in overlaps.items():
            for metric, series in values.get(cell, {}).items():
                if metric not in metrics:
                    continue
                for period, value in series.items():
                    annual = period.endswith("13")
                    selected = (start.year <= int(period[:4]) <= end.year) if annual else lower <= period <= upper
                    if annual != (grain == "yearly") or not selected or type(value) not in (int, float) or value == fill or not isfinite(value):
                        continue
                    total, coverage = totals[period].get(metric, (0.0, 0.0))
                    totals[period][metric] = total + value * weight, coverage + weight
        for period, matched in sorted(totals.items()):
            output.append({"loc_id": region, "time": period[:4] if grain == "yearly" else f"{period[:4]}-{period[4:]}",
                           **{metric: matched[metric][0] / matched[metric][1] if metric in matched else None for metric in metrics},
                           "valid_area_fraction": {metric: round(matched.get(metric, (0, 0))[1], 9) for metric in metrics}})
    result.update(query_mode="remote_fetch", rows=output[:limit], row_count=min(limit, len(output)), truncated=len(output) > limit)
    if not output:
        result["warnings"] = [{"code": "no_valid_observations", "message": "NASA POWER returned no valid observations for the selected grid cells and period."}]
    return result
