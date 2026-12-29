"""NASA POWER catalog entries and first-release monthly grid retrieval."""

from __future__ import annotations

from calendar import monthrange
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from functools import lru_cache
import hashlib
import json
import logging
from math import ceil, floor, isfinite
import os
from pathlib import Path
import re
import time
from urllib.parse import urlencode

import requests

from mapmover.duckdb_helpers import build_guarded_connection
from mapmover.runtime.grid_requests import Budget, boundary_route, grid_routes, plan_grid
from mapmover.runtime.remote_climate import BRIDGE_LABEL, WEIGHTING, describe, handoff_result, page, page_bounds
from mapmover.runtime.provider_limits import ProviderGate, ProviderBusy
from mapmover.paths import get_data_plane_mode
from mapmover.runtime.external_reference_adapters import administrative_loc_id_aliases
from mapmover.runtime.published_artifacts import artifact_ref, read_artifact_json


BASE = "https://power.larc.nasa.gov"
PACK_VERSION = "1.1.0"
ACCESS_LABEL = BRIDGE_LABEL
REFERENCE = f"{BASE}/docs/referencing/"
ATTRIBUTION = "Source: NASA Langley Research Center's Prediction Of Worldwide Energy Resources (POWER) project, supported by NASA's Earth Science Division."
DIRECT_VALUES = 10_000
DIRECT_REQUESTS = 6
_GATE = ProviderGate(1.0)
ARTIFACT_ROOT = "geometry/bridges/remote_packs/nasa_power"
USA_SOLAR_CROSSWALK = "usa_1_4_0_admin0_3_grid1deg.parquet"
LEGACY_SOLAR_CROSSWALK = "global_1deg_global_detail_1_1_0.parquet"
logger = logging.getLogger(__name__)


class PowerUnavailable(Exception):
    def __init__(self, status: str, url: str, upstream_status: int | None = None, *, retry_after=None):
        super().__init__(status)
        self.status = status
        self.url = url
        self.upstream_status = upstream_status
        self.retry_after = retry_after


class UnindexedPowerRegions(ValueError):
    def __init__(self, loc_ids: list[str], message: str):
        super().__init__(message)
        self.loc_ids = loc_ids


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
        "global_1_2_0_admin0_2_1deg_validated.parquet", (
            ("ALLSKY_SFC_SW_DWN", "Global horizontal irradiance", "kWh/m²/day", "1984-01", "2026-08"),
            ("ALLSKY_SFC_SW_DNI", "Direct normal irradiance", "kWh/m²/day", "2001-01", "2026-08"),
            ("ALLSKY_SFC_SW_DIFF", "Diffuse horizontal irradiance", "kWh/m²/day", "1984-01", "2026-08"),
            ("ALLSKY_SFC_LW_DWN", "Downward longwave radiation", "kWh/m²/day", "1984-01", "2026-08"),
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
            ("IMERG_PRECTOT", "Satellite-derived precipitation rate", "mm/day", "1998-01", "2026-11"),
        ),
    ),
}

PACK = "nasa_power"


def source_pack(source_id, metrics=None):
    """Resolve a source before touching weights. Old pack IDs remain grid keys."""
    if source_id is not None:
        matches = [key for key in PACKS if key + "_monthly" == source_id]
    elif isinstance(metrics, list) and metrics and all(isinstance(m, str) for m in metrics):
        matches = [key for key, pack in PACKS.items() if set(metrics) <= {m[0] for m in pack.metrics}]
    else:
        matches = []
    if len(matches) != 1:
        raise ValueError("Choose one NASA POWER source and its metrics from get_pack.")
    return matches[0]


def legacy_detail(pack_id, catalog):
    if pack_id not in PACKS:
        return None
    for source in catalog.get("sources", []):
        if source.get("pack_id") == PACK and source.get("source_id") == pack_id + "_monthly":
            detail = {k: v for k, v in source.items() if k not in
                      {"metrics", "source_id", "source_name", "time_granularity"}}
            return dict(detail, pack_id=pack_id, source_ids=[source["source_id"]], source_count=1,
                        metric_count=len(source["metrics"]))
    return None


def _group(records):
    first = records[0]
    access = dict(first["remote_access"])
    for key in ("community", "community_label", "coverage_note", "loc_id_coverage"):
        access.pop(key, None)
    access["metrics"] = {code: dict(info, source_id=r["source_id"])
                         for r in records for code, info in r["remote_access"]["metrics"].items()}
    access["sources"] = {r["source_id"]: dict(name=r["source_name"], grid_resolution=r["grid_resolution"],
                         community=r["remote_access"]["community"], coverage=r["geographic_coverage"],
                         temporal_coverage=r["temporal_coverage"]) for r in records}
    sample = dict(first["quick_start"]["first_query_template"], pack_id=PACK)
    spines = []
    for r in records:
        for spine in r["geographic_coverage"]["indexed_spines"]:
            if spine not in spines:
                spines.append(spine)
    summary = {k: v for k, v in first.items() if k not in
               {"source_id", "source_name", "metrics", "time_granularity", "subcategory", "llm_summary"}}
    summary.update(pack_id=PACK, pack_name="NASA POWER \u2014 Remote Climate & Solar Data", pack_version=PACK_VERSION,
                   source_ids=[r["source_id"] for r in records], source_count=len(records),
                   metric_count=len(access["metrics"]), remote_access=access,
                   temporal_coverage=dict(start=min(r["temporal_coverage"]["start"] for r in records),
                                          granularity="monthly"),
                   geographic_coverage=dict(first["geographic_coverage"], indexed_spines=spines),
                   quick_start=dict(first_query_template=sample, important_rules=[
                       "Choose one source per request. Grid resolution and coverage vary by source.", *QUERY_RULES]),
                   description="Monthly and annual climate data from " + ", ".join(r["source_name"] for r in records) + ".")
    if len(records) > 1:
        summary.update(grid_resolution="Varies by source",
                       source_coverage=dict(type="global", geometry_type="grid",
                                            grids={r["source_id"]: r["source_coverage"]["grid"] for r in records}))
    for row in records:
        source = access["sources"][row["source_id"]]
        source.update(metric_ids=row["metric_ids"], limits=row["remote_access"]["limits"])
    summary["metric_ids"] = list(access["metrics"])
    if "T2M" in summary["metric_ids"]:
        summary["description"] += (" For 2 m temperature use nasa_power_meteorology_monthly and T2M (°C). "
                                   "Set filters.time.granularity to yearly for annual values.")
    summary["temporal_coverage"]["end"] = max(r["temporal_coverage"]["end"] for r in records)
    summary["scopes"] = sorted({scope for row in records for scope in row["scopes"]})
    summary["geographic_levels"] = sorted({level for spine in spines for level in spine["admin_levels"]})
    summary["geographic_coverage"]["levels"] = summary["geographic_levels"]
    access["summary"] = "Monthly and annual climate and solar observations for indexed places. Select one source."
    return describe_power(summary, max(len(r["metrics"]) for r in records))


def describe_power(record, count):
    first_year = int(record["temporal_coverage"]["start"][:4])
    record["temporal_coverage"]["granularities"] = ["monthly", "yearly"]
    record["remote_access"]["availability_note"] = (
        "Coverage end is the last verified sample month. NASA may have newer data. "
        "Check each metric's start and last_verified before requesting a series.")
    return describe(record, tags=["climate", "solar", "radiation", "meteorology", "precipitation"],
                    related="gdex_era5_monthly", release="NASA POWER Monthly API, rolling by source",
                    checked=record["remote_access"]["metric_coverage_checked"], max_regions=50,
                    max_months=12*(date.today().year-first_year+1), max_metrics=count,
                    order="requested place then period", aliases=True,
                    temporal="NASA monthly or complete calendar-year values, UTC. No partial-month prorating.",
                    narrow="Excess requests or values return a NASA plan. Use one smaller place, one metric and "
                           "one calendar year. NASA transfers whole years even for one month.")


DESCRIPTIONS = {
    "nasa_power_solar_radiation": "Historical global, direct and diffuse sunlight and longwave radiation from NASA solar products. Monthly and annual series begin between 1984 and 2001 depending on the metric.",
    "nasa_power_meteorology": "MERRA-2 reanalysis of temperature, humidity, wind and pressure, plus corrected modeled precipitation. Monthly and annual series begin in 1981. For satellite-derived precipitation, use POWER IMERG.",
    "nasa_power_imerg_precipitation": "Satellite-derived IMERG precipitation rates, monthly and annual from 1998. Use POWER Meteorology for MERRA-2 modeled precipitation and related weather variables.",
}

QUERY_RULES = [
    "Use an indexed loc_id and time.value YYYY-MM or YYYY. A year returns monthly rows by default. "
    "Set filters.time.granularity to yearly for an annual value.",
    "A published one-to-one Global or country loc_id counterpart can be used when the supplied ID has no direct crosswalk. Results report the indexed ID used.",
    "DaedalMap fetches at most six NASA requests totaling 10,000 upstream values. Queries above either limit return a NASA request list and crosswalk links.",
    "Rows are area-weighted means of overlapping grid cells. For a place inside one cell, the result represents that cell; valid_area_fraction reports the share with data.",
]


@lru_cache(maxsize=2)
def _published_crosswalks(cache_minute: int) -> dict:
    try:
        manifest = read_artifact_json(f"{ARTIFACT_ROOT}/index.json")
        if not isinstance(manifest, dict) or manifest.get("schema_version") != 1:
            raise ValueError("Unsupported NASA POWER manifest")
        return {name: artifact_ref(f"{ARTIFACT_ROOT}/objects/{item['sha256']}/{name}").uri
                for name, item in manifest["files"].items()
                if name in {p.crosswalk for p in PACKS.values()} | {USA_SOLAR_CROSSWALK, LEGACY_SOLAR_CROSSWALK}
                and isinstance(item, dict) and re.fullmatch(r"[a-f0-9]{64}", str(item.get("sha256", "")))}
    except Exception as exc:
        logger.warning("NASA POWER release selector unavailable (%s)", type(exc).__name__)
        return {}


@lru_cache(maxsize=6)
def _grid_files(root: str | None, pin: str, pack_id: str, lane=None):
    """Keep the hosted collection independent of the GDEX index and local files."""
    if not re.fullmatch(r"[a-f0-9]{64}", pin):
        raise ValueError("Invalid POWER selection digest")
    base = "geometry/bridges/shared_grids"
    folder = Path(root).resolve(strict=True) if root else None
    if folder:
        doc = json.loads((folder / "bridge.json").read_bytes())
    else:
        doc = dict(read_artifact_json(f"{base}/collections/{pin}/index.json", lane="active"))
    embedded = doc.pop("bridge_sha256")
    raw = json.dumps(doc, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    if (doc["schema"] != "local_grid_collection_v1" or embedded != pin
            or hashlib.sha256(raw).hexdigest() != pin):
        raise ValueError("Unexpected POWER grid selection")
    files = {}
    for key, (digest, geo) in grid_routes(doc, pack_id, {"GLOBAL", "CAN", "USA"}).items():
        if folder is None:
            files[key] = artifact_ref(f"{base}/objects/{digest}.parquet", lane="active").uri, geo["version"]
            continue
        path = (folder / "objects" / f"{digest}.parquet").resolve(strict=True)
        if not path.is_relative_to(folder):
            raise ValueError("Invalid POWER partition path")
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError("POWER grid content differs from the selected release")
        files[key] = str(path), geo["version"]
    if (("GLOBAL", None) not in files
            or any(scope == "GLOBAL" and year is not None for scope, year in files)
            or any(type(year) is not int for scope, year in files if scope != "GLOBAL")):
        raise ValueError("Incomplete POWER grid collection")
    return files


def _selected_grids(pack_id):
    if get_data_plane_mode() == "cloud":
        pin = os.getenv("NASA_POWER_CLOUD_GRID_PIN")
        if not pin:
            return None
        lane = artifact_ref("geometry/bridges/shared_grids/index.json", lane="active").uri
        return _grid_files(None, pin, pack_id, lane)
    root = os.getenv("NASA_POWER_GRID_ROOT")
    return _grid_files(root, os.environ["NASA_POWER_GRID_PIN"], pack_id) if root else None


def _grid_pin():
    return os.environ["NASA_POWER_CLOUD_GRID_PIN" if get_data_plane_mode() == "cloud" else "NASA_POWER_GRID_PIN"]


def configured_pack(pack_id: str) -> tuple[PowerPack, str, str | None] | None:
    root = os.environ.get("NASA_POWER_CROSSWALK_ROOT")
    pack = PACKS.get(pack_id)
    if pack is None:
        return None
    grids = _selected_grids(pack_id)
    if grids:
        return pack, grids["GLOBAL", None][0], None
    if root:
        crosswalk = Path(root) / pack.crosswalk
        if not crosswalk.is_file() and pack_id == "nasa_power_solar_radiation":
            crosswalk = Path(root) / LEGACY_SOLAR_CROSSWALK
        if not crosswalk.is_file():
            return None
        supplement = Path(root) / USA_SOLAR_CROSSWALK
        return pack, str(crosswalk), str(supplement) if pack_id == "nasa_power_solar_radiation" and supplement.is_file() else None
    if get_data_plane_mode() == "cloud":
        files = _published_crosswalks(int(time.monotonic() // 60))
        crosswalk = files.get(pack.crosswalk)
        if pack_id == "nasa_power_solar_radiation":
            crosswalk = crosswalk or files.get(LEGACY_SOLAR_CROSSWALK)
        if crosswalk:
            return pack, crosswalk, files.get(USA_SOLAR_CROSSWALK) if pack_id == "nasa_power_solar_radiation" else None
    return None


def add_remote_catalog(catalog: dict) -> dict:
    """Admit only remote packs with a configured grid-to-place crosswalk."""
    packs = list(catalog.get("packs") or [])
    sources = list(catalog.get("sources") or [])
    existing = {pack.get("pack_id") for pack in packs}
    if PACK in existing:
        return catalog
    records = []
    for pack_id, pack in PACKS.items():
        configured = configured_pack(pack_id)
        if pack_id in existing or configured is None:
            continue
        variants = {code: {"name": name, "units": units, "start": start, "last_verified": end,
                           "aggregation": "area_weighted_mean"}
                    for code, name, units, start, end in pack.metrics}
        if "ALLSKY_SFC_LW_DWN" in variants:
            variants["ALLSKY_SFC_LW_DWN"]["start_note"] = (
                "Earliest verified month. Some locations first report in January 1988."
            )
        if "IMERG_PRECTOT" in variants:
            variants["IMERG_PRECTOT"]["start_note"] = (
                "January 1998 was verified in the POWER monthly regional API. "
                "POWER's daily methodology lists a June 1998 start."
            )
        source_id = pack_id + "_monthly"
        global_release = "1.1.0" if configured[1].endswith(LEGACY_SOLAR_CROSSWALK) else "1.2.0"
        spines = [{"scope": "global", "family_id": "administrative", "admin_levels": [0, 1, 2],
                   "geometry_release": global_release}]
        if configured[2]:
            spines.append({"scope": "USA", "family_id": "administrative", "admin_levels": [0, 1, 2, 3],
                           "geometry_release": "1.4.0"})
        grids = _selected_grids(pack_id)
        if grids:
            spines = [{"scope": scope, "family_id": "administrative", "geometry_release": version,
                       "admin_levels": [0, 1, 2, 3] if year else [0, 1, 2],
                       **({"boundary_year": year} if year else {})}
                      for (scope, year), (_, version) in sorted(grids.items())]
        coverage = {"type": "global", "levels": [0, 1, 2], "basis": "crosswalk", "indexed_spines": spines}
        source_coverage = {"type": "global", "geometry_type": "grid",
                           "grid": {"latitude_step": pack.dy, "longitude_step": pack.dx, "unit": "degree"}}
        sample = {"pack_id": pack_id, "source_id": source_id, "metrics": [pack.metrics[0][0]],
                  "filters": {"region_ids": ["AND"], "time": {"value": 2024, "granularity": "yearly"}}, "limit": 12}
        rights = {"citation": {"text": ATTRIBUTION, "url": REFERENCE},
                  "attribution": {"text": ATTRIBUTION},
                  "license": {"name": "CC BY 4.0", "url": "https://creativecommons.org/licenses/by/4.0/"},
                  "hosted_access": {"publication_ready": True}}
        record = {
            "pack_id": pack_id, "pack_name": pack.title,
            "dataset": "POWER", "publisher": "NASA", "subcategory": pack_id.removeprefix("nasa_power_"), "description": DESCRIPTIONS[pack_id],
            "pack_version": PACK_VERSION, "build_published_at": "2026-12-10",
            "access_mode": "remote",
            "product_policy": {"pricing": "free", "query_profile": "standard_data"}, "access_label": ACCESS_LABEL, "provider": "NASA POWER", "grid_resolution": pack.grid,
            "downloadable_available": False,
            "license": "CC BY 4.0", "citation": rights["citation"], "attribution_text": ATTRIBUTION, "material_policy": rights,
            "source_citations": [{"source_system": "NASA POWER", "source_url": REFERENCE, "citation": ATTRIBUTION}],
            "supported_query_shapes": ["one or more indexed loc_ids with monthly or calendar-year metric values"],
            "quick_start": {"first_query_template": sample, "important_rules": QUERY_RULES},
            "source_url": BASE, "scope": "global", "scopes": ["global"], "geographic_coverage": coverage,
            "source_coverage": source_coverage,
            "geographic_levels": [0, 1, 2], "catalog_surfaces": ["api", "mcp"],
            "temporal_coverage": {"start": min(m[3] for m in pack.metrics), "granularity": "monthly"},
            "remote_access": {"cadences": ["monthly", "yearly"], "community": pack.community, "time_standard": "UTC",
                              "summary": "DaedalMap resolves indexed places to NASA grid cells and queries NASA POWER on demand.",
                              "geographic_binding": {
                                  "indexed_boundary": "POWER uses a directly indexed loc_id when available. Otherwise it uses a published one-to-one administrative ID alias if the counterpart is indexed in this pack.",
                                  "identity_alias": "A published alias links identifiers for the same administrative entity. Aliases can link different boundary versions or outlines and are assigned independently of measured overlap percentages.",
                                  "measured_overlap": "Overlap relationships report how much of each boundary is shared and may identify alternatives. POWER uses only direct entries and published identity aliases for automatic binding.",
                                  "result_field": "region_id_bindings maps each translated input loc_id to the indexed boundary used for retrieval. rows[].loc_id keeps the requested ID.",
                              },
                              "results": {
                                  "remote_fetch": "Use the returned rows as area-weighted values for each loc_id and period. Check units and valid_area_fraction before interpreting them.",
                                  "remote_handoff": "Use the NASA request list in next_step.plan.requests for grid-cell data. Follow guidance to see whether a narrower get_data call can return area-weighted rows.",
                              },
                              "community_label": "Hydrology" if pack.community == "HY" else "Renewable Energy",
                              "coverage_note": "Country coverage follows the indexed geometry, including its islands and overseas parts. For example, the Netherlands includes Caribbean cells and Denmark includes the Faroes, with Greenland indexed separately. Only Solar & Radiation currently has the supplemental USA 0–3 crosswalk.",
                              "direct_values": DIRECT_VALUES, "direct_requests": DIRECT_REQUESTS, "metric_coverage_checked": "2026-12-10",
                              "loc_id_coverage": spines, "metrics": variants},
        }
        if grids:
            record["scopes"] = sorted({s["scope"] if s["scope"] != "GLOBAL" else "global" for s in spines})
            record["geographic_levels"] = sorted({level for s in spines for level in s["admin_levels"]})
            record["remote_access"]["coverage_note"] = (
                "Country boundaries default to the latest indexed edition. Choose an exact indexed "
                "boundary_year from get_pack. Observation time is separate. Omit boundary_year for GLOBAL IDs."
            )
        record["temporal_coverage"]["end"] = max(m[4] for m in pack.metrics)
        record["geographic_coverage"]["levels"] = sorted({l for s in spines for l in s["admin_levels"]})
        record["metric_ids"] = list(variants)
        record["quick_start"]["first_query_template"] = dict(sample, pack_id=PACK)
        describe_power(record, len(variants))
        records.append({**record, "pack_id": PACK, "source_count": 1, "metric_count": len(variants), "llm_summary": DESCRIPTIONS[pack_id], "source_id": source_id, "source_name": pack.title, "time_granularity": "monthly",
                        "metrics": {code: {"name": details["name"], "unit": details["units"],
                                           "aggregation": details["aggregation"]} for code, details in variants.items()}})
    if records:
        packs.append(_group(records))
        sources.extend(records)
    return {**catalog, "packs": packs, "sources": sources, "total_packs": len(packs), "total_sources": len(sources)}


def _read_weights(path: str, supplement: str | None, regions: list[str], used=None, *, exact=False) -> tuple[dict, dict[str, str]]:
    statement = """SELECT loc_id, grid_row, grid_col, shape_fraction FROM read_parquet(?)
                   WHERE loc_id IN (SELECT unnest(?)) AND shape_fraction > 0"""
    weights = defaultdict(dict)
    with build_guarded_connection(configure_cloud=path.startswith("s3://")) as db:
        for artifact in (path, supplement):
            missing = sorted(set(regions) - weights.keys())
            if artifact and missing:
                for region, row, col, fraction in db.execute(statement, [artifact, missing]).fetchall():
                    weights[region][(row, col)] = fraction
                    if used is not None:
                        used.add(artifact)
        missing = sorted(set(regions) - weights.keys())
        aliases = administrative_loc_id_aliases(missing) if missing and not exact else {}
        for artifact in (path, supplement):
            parents = sorted({aliases[loc_id] for loc_id in missing if loc_id in aliases and aliases[loc_id] not in weights})
            if artifact and parents:
                for region, row, col, fraction in db.execute(statement, [artifact, parents]).fetchall():
                    weights[region][(row, col)] = fraction
                    if used is not None:
                        used.add(artifact)
    bindings = {loc_id: loc_id if loc_id not in aliases else aliases[loc_id]
                for loc_id in regions if (loc_id in weights or aliases.get(loc_id) in weights)}
    if set(bindings) != set(regions):
        missing = sorted(set(regions) - bindings.keys())
        if exact:
            raise UnindexedPowerRegions(missing, "No exact ID on the selected boundary_year: " + ", ".join(missing))
        message = f"These loc_ids are outside this pack's configured crosswalk: {', '.join(missing)}."
        if any("-" in loc_id for loc_id in missing):
            message += (" No indexed exact counterpart was found. Inspect published boundary relationships where "
                        "available, or use resolve_point with coordinates inside the place, "
                        "scope_id=GLOBAL and family=administrative to find the Global boundary at that point. "
                        "A containing region can cover a much larger area. Its climate describes that region, "
                        "not the requested place. Only query it if that geographic scope is intended.")
        raise UnindexedPowerRegions(missing, message + " See get_pack for indexed spines.")
    return {loc_id: weights[indexed] for loc_id, indexed in bindings.items()}, bindings


def crosswalk_page(pack_id: str, config, loc_id: str, offset: int, limit: int, boundary_year=None) -> dict:
    pack, path, supplement = config
    selected_grids = _selected_grids(pack_id)
    selection = {}
    if selected_grids:
        key = boundary_route(selected_grids, loc_id, boundary_year)
        path, release = selected_grids[key]
        supplement = None
        selection["geometry_release"] = release
        if key[1] is not None:
            selection["boundary_year"] = key[1]
    elif boundary_year is not None:
        raise ValueError("See get_pack for indexed boundary_year options.")
    statement = """
        SELECT grid_row, grid_col, shape_fraction FROM read_parquet(?)
        WHERE loc_id = ? AND shape_fraction > 0
        ORDER BY grid_row, grid_col LIMIT ? OFFSET ?
    """
    indexed_loc_id = loc_id
    with build_guarded_connection(configure_cloud=path.startswith("s3://")) as db:
        def read_page(candidate: str):
            for artifact in (path, supplement):
                if artifact:
                    page = db.execute(statement, [artifact, candidate, limit + 1, offset]).fetchall()
                    if page or (offset and db.execute(statement, [artifact, candidate, 1, 0]).fetchone()):
                        return page
            return None

        rows = read_page(loc_id)
        if rows is None and "boundary_year" not in selection:
            alias = administrative_loc_id_aliases([loc_id]).get(loc_id)
            if alias:
                rows = read_page(alias)
                if rows is not None:
                    indexed_loc_id = alias
    rows = rows or []
    next_url = None
    if len(rows) > limit:
        params = {"loc_id": loc_id, "offset": offset + limit, "limit": limit}
        if "boundary_year" in selection:
            params["boundary_year"] = selection["boundary_year"]
        base = "" if selected_grids and get_data_plane_mode() != "cloud" else "https://app.daedalmap.com"
        next_url = f"{base}/api/v1/packs/{pack_id}/crosswalk?{urlencode(params)}"
    return {**selection, "pack_id": pack_id, "loc_id": loc_id, "indexed_loc_id": indexed_loc_id,
            "grid_resolution": pack.grid, "offset": offset,
            "weight_definition": "Fraction of the indexed place's area that overlaps this NASA POWER cell. "
                                 "For each metric and period, divide the sum of value times area_weight "
                                 "by the sum of area_weight for cells with valid values.",
            "cells": [{"grid_row": row, "grid_col": col, "latitude": round(pack.lat0 + row * pack.dy, 6),
                       "longitude": round(pack.lon0 + col * pack.dx, 6), "area_weight": weight}
                      for row, col, weight in rows[:limit]], "next_url": next_url}


def indexed_admin1_tool_step(pack_id: str, country: str, *, offset: int = 0, limit: int = 100) -> dict:
    search = f"admin1:{country}"
    if offset or limit != 100:
        search += f":{offset}:{limit}"
    return {"tool": "get_pack", "arguments": {"pack_id": pack_id, "search": search}}


def indexed_admin1_page(pack_id: str, config, country: str, offset: int, limit: int) -> dict:
    from mapmover.runtime.reference_graph import identities

    _, path, supplement = config
    selected_grids = _selected_grids(pack_id)
    if selected_grids:
        path = selected_grids[boundary_route(selected_grids, country)][0]
    with build_guarded_connection(configure_cloud=path.startswith("s3://")) as db:
        rows = db.execute(
            """SELECT DISTINCT loc_id FROM read_parquet(?)
               WHERE admin_level = 1 AND starts_with(loc_id, ?) AND shape_fraction > 0
               ORDER BY loc_id LIMIT ? OFFSET ?""",
            [path, country + "-", limit + 1, offset],
        ).fetchall()
    ids = [row[0] for row in rows[:limit]]
    names = {item["loc_id"]: item["name"] for item in identities(ids)}
    next_url = None
    next_tool = None
    if len(rows) > limit:
        params = urlencode({"country": country, "offset": offset + limit, "limit": limit})
        next_url = f"https://app.daedalmap.com/api/v1/packs/{pack_id}/admin1?{params}"
        next_tool = indexed_admin1_tool_step(pack_id, country, offset=offset + limit, limit=limit)
    return {"pack_id": pack_id, "country": country, "admin_level": 1,
            "regions": [{"loc_id": loc_id, "name": names.get(loc_id)} for loc_id in ids],
            "next_url": next_url, "next_tool": next_tool}


def _date_bound(value, *, end=False):
    if type(value) is int or (isinstance(value, str) and re.fullmatch(r"[0-9]{4}", value)):
        return date(int(value), 12 if end else 1, 31 if end else 1)
    if isinstance(value, str) and re.fullmatch(r"[0-9]{4}-[0-9]{2}", value):
        first = date.fromisoformat(value + "-01")
        return first.replace(day=monthrange(first.year, first.month)[1]) if end else first
    return date.fromisoformat(value)


def _axis(indices, origin, step, extent):
    low = origin + min(indices) * step - step / 2
    high = origin + max(indices) * step + step / 2
    span = max(ceil(2 / step) * step, high - low)
    low = max(-extent, min(low, extent - span))
    low, high = round(low, 6), round(low + span, 6)
    # POWER subtracts parsed bounds. For example -1.3 - (-3.3) rounds
    # below its 2 degree minimum. Nudge an edge without crossing a cell centre.
    if high - low < 2:
        if high < extent:
            high = round(high + 0.000001, 6)
        else:
            low = round(low - 0.000001, 6)
    elif 10 < high - low < 10.000001:
        high = round(high - 0.000001, 6)
    return low, high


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
        baseline = [single]
    else:
        dy, dx = floor(10 / pack.dy), floor(10 / pack.dx)
        tiles = defaultdict(set)
        for row, col in cells:
            tiles[row // dy, col // dx].add((row, col))
        baseline = [_request(pack, group, [metric], start, end)
                    for _, group in sorted(tiles.items()) for metric in metrics]
    if len(baseline) <= DIRECT_REQUESTS and sum(p["estimated_values"] for p in baseline) <= DIRECT_VALUES:
        return baseline
    # Retain NASA's point/region rules and its own padded, whole-year cost.
    # Only optimize sparse selections. A dense region has no empty strips to cut.
    factor = len(metrics) * 13 * (end.year - start.year + 1)
    if cells and len(cells) * factor <= DIRECT_VALUES and len(metrics) <= DIRECT_REQUESTS:
        budget = Budget(DIRECT_VALUES, DIRECT_REQUESTS // len(metrics), DIRECT_VALUES)
        candidate = plan_grid(cells, budget, values_per_cell=factor, min_saving=1)
        if candidate.fits and len(candidate.boxes) > 1:
            requests = []
            for top, bottom, left, right in candidate.boxes:
                group = {cell for cell in cells if top <= cell[0] <= bottom and left <= cell[1] <= right}
                for metric in metrics:
                    requests.append(_request(pack, group, [metric], start, end))
            if all(requests) and sum(p["estimated_values"] for p in requests) <= DIRECT_VALUES:
                return requests
    return baseline


def _fetch(plan, pack, wanted_cells):
    # Repeated pages share a bounded, process-local cache of successful provider reads.
    return _fetch_cells(plan["url"], pack, frozenset(wanted_cells), int(time.monotonic() // 300))


@lru_cache(maxsize=16)
def _fetch_cells(url, pack, wanted_cells, epoch):
    try:
        with _GATE.slot():
            response = requests.get(url, timeout=(4, 18), allow_redirects=False)
            if response.status_code == 429:
                seconds = _GATE.cooldown(response.headers.get("Retry-After"))
                raise PowerUnavailable("api_rate_limited", url, 429, retry_after=seconds)
    except ProviderBusy as exc:
        raise PowerUnavailable("provider_busy", url, retry_after=exc.seconds) from exc
    except requests.RequestException as exc:
        raise PowerUnavailable("api_down", url) from exc
    if response.status_code != 200:
        if response.status_code >= 500:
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
    return values, fill, sources, header.get("api") or {}


def _rainfall_shift_warnings(rows):
    """Screen complete consecutive years, separately for each area and product."""
    from statistics import median

    series = defaultdict(dict)
    for row in rows:
        for metric, value in row.get("precipitation_total_mm", {}).items():
            if value is not None:
                series[row["loc_id"], metric][int(row["time"])] = value
    for (region, metric), values in series.items():
        for end in sorted(values, reverse=True):
            if not all(year in values for year in range(end - 9, end + 1)):
                continue
            before = median(values[y] for y in range(end - 9, end - 4))
            after = median(values[y] for y in range(end - 4, end + 1))
            if abs(after - before) >= max(250, before * 0.5):
                yield {"code": "precipitation_series_shift", "loc_id": region, "metric": metric,
                       "periods": [[end - 9, end - 5], [end - 4, end]],
                       "median_annual_mm": [round(before, 2), round(after, 2)],
                       "message": "Adjacent five-year rainfall medians differ by at least 50% of the first "
                                  "median and 250 mm. Check another source before combining periods. "
                                  "This screen cannot distinguish climate variability from a source change."}
                break


def query_remote(pack_id: str, config, payload: dict, *, plan_only=False) -> dict:
    pack, path, supplement = config
    source_id = pack_id + "_monthly"
    if set(payload) - {"request_id", "pack_id", "source_id", "metrics", "filters", "limit", "offset", "output", "sort"}:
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
    if not isinstance(filters, dict) or set(filters) - {"region_ids", "time", "boundary_year"} or payload.get("sort"):
        raise ValueError("POWER supports region_ids and time filters in this release.")
    regions = filters.get("region_ids")
    if not isinstance(regions, list) or not 1 <= len(regions) <= 50 or not all(isinstance(r, str) and 0 < len(r) <= 150 for r in regions):
        raise ValueError("Select 1 to 50 canonical loc_ids in filters.region_ids.")
    regions = [region.strip().upper() for region in regions]
    if not all(regions) or len(set(regions)) != len(regions):
        raise ValueError("Supply unique nonempty loc_ids.")
    time_filter = filters.get("time")
    if not isinstance(time_filter, dict) or set(time_filter) - {"value", "start", "end", "granularity", "fallback", "max_age"}:
        raise ValueError("Supply a bounded filters.time range or value.")
    if time_filter.get("fallback", "previous") not in ("exact", "previous"):
        raise ValueError("Use previous or exact for time.fallback.")
    grain = time_filter.get("granularity", "monthly")
    from contracts.observation_semantics import validate_max_age, earliest_period
    validate_max_age(time_filter)
    if "max_age" in time_filter and not (grain == "monthly" and len(metrics) == 1
            and re.fullmatch(r"[0-9]{4}-[0-9]{2}", str(time_filter["value"]))):
        raise ValueError("Use max_age with one monthly POWER metric and YYYY-MM.")
    if grain not in ("monthly", "yearly"):
        raise ValueError("This source supports monthly and yearly values.")
    try:
        start = _date_bound(time_filter.get("value", time_filter.get("start")))
        end = _date_bound(time_filter.get("value", time_filter.get("end")), end=True)
    except (ValueError, TypeError) as exc:
        raise ValueError("Use integer years or ISO dates for both time bounds.") from exc
    if "value" in time_filter and ("start" in time_filter or "end" in time_filter):
        raise ValueError("Use a single time value or a start and end range.")
    first_year = min(int(m[3][:4]) for m in pack.metrics)
    if start > end or end > date(date.today().year, 12, 31) or start.year < first_year:
        raise ValueError(f"Use an ordered range from {first_year} through the current year for this source.")
    if grain == "yearly" and ((start.month, start.day) != (1, 1) or (end.month, end.day) != (12, 31)):
        raise ValueError("Yearly POWER values require complete calendar years.")
    if end.strftime("%Y-%m") < max(definitions[m][3] for m in metrics):
        raise ValueError("The time range precedes the selected metrics' verified coverage.")
    offset, limit = page_bounds(payload)
    selected_grids = _selected_grids(pack_id)
    year = filters.get("boundary_year")
    if "boundary_year" in filters and type(year) is not int:
        raise ValueError("Supply boundary_year as an integer.")
    used = set()
    route_by_region = {}
    if selected_grids:
        by_route = defaultdict(list)
        for region in regions:
            key = boundary_route(selected_grids, region, year)
            by_route[key].append(region)
            route_by_region[region] = key
        weights, bindings = {}, {}
        for key, group in by_route.items():
            artifact, _ = selected_grids[key]
            group_weights, group_bindings = _read_weights(artifact, None, group, exact=key[1] is not None)
            weights.update(group_weights)
            bindings.update(group_bindings)
    else:
        if year is not None:
            raise ValueError("See get_pack for indexed boundary_year options.")
        weights, bindings = _read_weights(path, supplement, regions, used)
    cells = set().union(*(set(w) for w in weights.values()))
    plans = _requests(pack, cells, metrics, start, end)
    result = {"request_id": payload.get("request_id"), "pack_id": pack_id, "source_id": source_id,
              "access_mode": "remote",
              "access_label": ACCESS_LABEL,
              "rows": [], "row_count": 0, "filters_applied": filters,
              "provenance": {"provider": "NASA POWER", "citation": ATTRIBUTION, "citation_url": REFERENCE,
                             "license": "CC BY 4.0", "grid_resolution": pack.grid, "time_standard": "UTC",
                             "aggregation": "area_weighted_mean", "units": {m: definitions[m][2] for m in metrics}}}
    if any(definitions[m][2] == "mm/day" for m in metrics):
        result["provenance"]["precipitation_note"] = (
            "Rainfall in mm/day is a mean daily rate. For a complete year, sum each monthly rate "
            "times its calendar days. Check all 12 months and valid_area_fraction before reporting a total."
        )
    translated = {loc_id: indexed for loc_id, indexed in bindings.items() if loc_id != indexed}
    if translated:
        result["region_id_bindings"] = translated
    value_count = sum(plan["estimated_values"] for plan in plans)
    base = "" if selected_grids and get_data_plane_mode() != "cloud" else "https://app.daedalmap.com"
    if selected_grids:
        result["provenance"]["grid_collection_sha256"] = _grid_pin()
    crosswalks = {}
    for loc_id in regions:
        params = {"loc_id": loc_id}
        edition = route_by_region.get(loc_id, (None, None))[1]
        if edition is not None:
            params["boundary_year"] = edition
        crosswalks[loc_id] = f"{base}/api/v1/packs/{pack_id}/crosswalk?{urlencode(params)}"
    # Attribute only the actual files that supplied weights, including verified aliases.
    if selected_grids:
        releases = {scope: dict(geometry_release=selected_grids[scope, edition][1], boundary_year=edition)
                    for scope, edition in by_route}
        result["provenance"]["boundary_selection"] = {
            scope: info["boundary_year"] or "undated" for scope, info in releases.items()}
    else:
        releases = {}
        if supplement in used:
            releases["USA"] = dict(geometry_release="1.4.0", boundary_year=None)
        if path in used:
            version = "1.1.0" if path.endswith(LEGACY_SOLAR_CROSSWALK) else "1.2.0"
            releases["GLOBAL"] = dict(geometry_release=version, boundary_year=None)
    result["provenance"].update(source_dataset=pack.title, source_release="Rolling POWER Monthly API",
                                geometry=releases, spatial_aggregation=WEIGHTING,
                                temporal_aggregation=f"NASA {grain} values in UTC",
                                last_verified_month={m: definitions[m][4] for m in metrics})
    exceeded_limits = []
    if len(plans) > DIRECT_REQUESTS:
        exceeded_limits.append("request_limit")
    if value_count > DIRECT_VALUES:
        exceeded_limits.append("value_limit")
    if exceeded_limits:
        narrower = None
        limit_note = (f"This selection needs {len(plans)} NASA requests and about {value_count:,} upstream values. "
                      f"Direct fetch supports up to {DIRECT_REQUESTS} requests and {DIRECT_VALUES:,} values in total.")
        admin1_url = None
        if len(regions) > 1:
            advice = ("Try one get_data call per place first. For a place that still exceeds the budget, "
                      "choose a smaller indexed area.")
        else:
            minimum = plans if len(metrics) == 1 and start.year == end.year else _requests(
                pack, cells, metrics[:1], start, start,
            )
            if len(minimum) > DIRECT_REQUESTS or sum(plan["estimated_values"] for plan in minimum) > DIRECT_VALUES:
                place = regions[0]
                advice = f"{place} exceeds this pack's direct-fetch budget even for one metric and one year. Choose a smaller indexed area."
                if year is None and re.fullmatch(r"[A-Z]{3}", place):
                    admin1_url = f"{base}/api/v1/packs/{pack_id}/admin1?country={place}"
                    advice = (f"{place} exceeds this pack's direct-fetch budget even for one metric and one year. "
                              "List its indexed Admin 1 regions using next_step.plan.admin1_tool or admin1_url, then try a region in get_data.")
            else:
                reductions = []
                if len(metrics) > 1:
                    reductions.append("fewer metrics")
                if start.year != end.year:
                    reductions.append("a range covering fewer calendar years")
                advice = f"Try {' or '.join(reductions)}."
                if start.year != end.year:
                    first_period = {"value": start.year, "granularity": grain}
                    if start.month != 1:
                        first_period = {"start": start.strftime("%Y-%m"), "end": f"{start.year}-12"}
                    narrower = dict(pack_id=PACK, source_id=source_id, metrics=metrics[:1],
                                    filters={**filters, "time": first_period})
                    advice += " The example keeps your place and selects the first year. Request each remaining year separately."
        result.update(query_mode="remote_handoff", guidance={
            "action": "run_source_queries_or_narrow_request",
            "message": f"{limit_note} Run the URLs in next_step.plan.requests directly at NASA and apply "
                       f"the crosswalk weights to the grid cells. {advice}",
        }, next_step={
            "action": "open_source_query" if len(plans) == 1 else "run_source_queries",
            "url": plans[0]["url"] if len(plans) == 1 else BASE,
            "plan": {"request_count": len(plans), "target_cells": len(cells), "requests": plans,
                     "result_grain": "grid_cell", "direct_value_limit": DIRECT_VALUES,
                     "direct_request_limit": DIRECT_REQUESTS, "estimated_values": value_count,
                     "reason": exceeded_limits[-1], "exceeded_limits": exceeded_limits,
                     "crosswalks": crosswalks,
                     **({"admin1_url": admin1_url, "admin1_tool": indexed_admin1_tool_step(pack_id, regions[0])}
                        if admin1_url else {}),
                     "provider_guidance_url": f"{BASE}/docs/tutorials/service-data-request/api/",
                     "note": "These URLs run directly against NASA POWER. NASA's rate limits and data terms apply. "
                             "Regional results include padding cells. Use the crosswalk links to keep the overlapping cells "
                             "and apply their area weights to calculate place-level values."},
        })
        example = dict(pack_id=PACK, source_id=source_id, metrics=metrics[:1],
                       filters=dict(region_ids=["AND"], time={"value": "2024-01"}))
        return handoff_result(result, payload, narrower or example)

    if plan_only:
        return dict(result, query_mode="remote_fetch", plan_only=True, crosswalks=crosswalks,
                    planned_requests=len(plans), upstream_values=value_count)
    values = defaultdict(dict)
    sources = set()
    api = {}
    deadline = time.monotonic() + 32
    for plan in plans:
        if time.monotonic() >= deadline:
            raise PowerUnavailable("query_deadline", plan["url"])
        batch, fill, tags, provider_api = _fetch(plan, pack, cells)
        for cell, series_by_metric in batch.items():
            for metric, series in series_by_metric.items():
                values[cell].setdefault(metric, {}).update({period: value for period, value in series.items() if value != fill})
        sources.update(tags)
        api = api or provider_api
    result["provenance"].update(source_tags=sorted(sources), source_requests=[plan["url"] for plan in plans],
                                provider_service="NASA POWER Monthly API", provider_api=api, accessed_on=date.today().isoformat())
    result["provenance"]["verified_on"] = date.today().isoformat()
    if api:
        result["provenance"]["source_release"] = api
    result["crosswalks"] = crosswalks
    lower, upper = start.strftime("%Y%m"), end.strftime("%Y%m")
    # POWER already delivers calendar years. Search only the data in that
    # response and preserve explicit ranges and multi-month requests.
    prior_month = (grain == "monthly" and len(metrics) == 1
                   and time_filter.get("fallback", "previous") == "previous"
                   and re.fullmatch(r"[0-9]{4}-[0-9]{2}", str(time_filter.get("value", ""))))
    if prior_month:
        lower = lower[:4] + "01"
        if "max_age" in time_filter:
            lower = max(lower, earliest_period(time_filter["value"], time_filter["max_age"]).replace("-", ""))
    output = []
    missing_periods = []
    expected_count = end.year - start.year + 1 if grain == "yearly" else (end.year - start.year) * 12 + end.month - start.month + 1
    for region, overlaps in weights.items():
        totals = defaultdict(dict)
        rain = defaultdict(float)
        rain_months = defaultdict(int)
        for cell, weight in overlaps.items():
            for metric, series in values.get(cell, {}).items():
                if metric not in metrics:
                    continue
                for period, value in series.items():
                    annual = period.endswith("13")
                    metric_start = definitions[metric][3].replace("-", "")
                    if (grain == "yearly" and not annual and definitions[metric][2] == "mm/day"
                            and max(lower, metric_start) <= period <= upper and re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", period)
                            and type(value) in (int, float) and isfinite(value) and value >= 0):
                        key = (metric, period[:4])
                        rain[key] += value * weight * monthrange(int(period[:4]), int(period[4:]))[1]
                        rain_months[key] += 1
                    selected = (max(start.year, int(metric_start[:4])) <= int(period[:4]) <= end.year
                                if annual else max(lower, metric_start) <= period <= upper)
                    if annual != (grain == "yearly") or not selected or type(value) not in (int, float) or not isfinite(value):
                        continue
                    total, coverage = totals[period].get(metric, (0.0, 0.0))
                    totals[period][metric] = total + value * weight, coverage + weight
        if prior_month and totals:
            last = max(totals)
            totals = {last: totals[last]}
        for period, matched in sorted(totals.items()):
            period_label = period[:4] if grain == "yearly" else f"{period[:4]}-{period[4:]}"
            output.append({"loc_id": region, "time": period_label,
                           "timestamp": f"{period_label}-01-01" if grain == "yearly" else f"{period_label}-01",
                           **{metric: matched[metric][0] / matched[metric][1] if metric in matched else None for metric in metrics},
                           "valid_area_fraction": {metric: round(matched.get(metric, (0, 0))[1], 9) for metric in metrics}})
            if grain == "yearly" and "precipitation_note" in result["provenance"]:
                result["provenance"]["precipitation_note"] = (
                    "Provider rates are mm/day. precipitation_total_mm is derived from monthly rates "
                    "times calendar days, weighted by area. Null means incomplete monthly or spatial coverage."
                )
                output[-1]["precipitation_total_mm"] = {
                    m: rain[m, period_label] if rain_months[m, period_label] == 12 * len(overlaps)
                    and abs(sum(overlaps.values()) - 1) < 1e-6 else None
                    for m in metrics if definitions[m][2] == "mm/day"
                }
        for metric in metrics:
            observed = sum(metric in matched for matched in totals.values())
            if observed < expected_count:
                missing_periods.append({"loc_id": region, "metric": metric,
                                        "requested_periods": expected_count, "periods_with_values": observed})
    result["provenance"]["cells_by_place"] = {loc: len(group) for loc, group in weights.items()}
    if missing_periods and output:
        result["warnings"] = [{"code": "partial_temporal_coverage", "message": "Some requested periods had no usable values.",
                               "coverage": missing_periods}]
    if grain == "yearly":
        for warning in _rainfall_shift_warnings(output):
            result.setdefault("warnings", []).append(warning)
    page(result, output, offset, limit)
    if prior_month:
        from contracts.observation_semantics import previous_observation
        for row in result["rows"]:
            if row["time"] != time_filter["value"]:
                row["requested_time"] = time_filter["value"]
                note = previous_observation(time_filter["value"], row["time"], row["loc_id"])
                row.update(fallback_age=note["age"], fallback_age_unit=note["age_unit"])
                result.setdefault("warnings", []).append(note)
    if not output:
        result["warnings"] = [{"code": "no_valid_observations", "message": "NASA POWER returned no valid observations for the selected grid cells and period."}]
        result["guidance"] = {"action": "check_metric_coverage",
                              "message": "NASA POWER supplied no usable values for this selection. Inspect the metric's coverage in get_pack or try another place or period."}
        if prior_month:
            result["guidance"]["message"] = (
                f"No observation for {time_filter['value']} or within the allowed earlier months of that year. "
                "Earlier years were not searched.")
    return result
