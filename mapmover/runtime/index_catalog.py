"""Published place-to-source indexes. Discovery never contacts upstream providers."""
from functools import lru_cache
import json
import logging
import os
from pathlib import Path
import re

from mapmover.catalog_cache_policy import control_catalog_cache_epoch
from mapmover.paths import get_data_plane_mode
from mapmover.runtime.published_artifacts import read_artifact_json


OWNERS = {"currency_fx": "currency", "global_building_atlas": "global_building_atlas", "cmip6": "cmip6"}
BUILDING_PAGE_SIZE = 5
EXECUTION = {"currency_fx": "remote_fetch", "cmip6": "cell_index", "global_building_atlas": "file_index"}
ROOT = "geometry/bridges/remote_packs"
COMMON = "Select one Global Admin 0–2 loc_id or a verified administrative alias and one metric."


@lru_cache(maxsize=12)
def _selection(pack_id, root, epoch):
    path = f"{ROOT}/{OWNERS[pack_id]}/index.json"
    try:
        selector = (json.loads((Path(root) / path).read_bytes()) if root
                    else read_artifact_json(path, lane="published"))
    except Exception as exc:
        # An absent or unavailable selector affects only its own entry.
        logging.getLogger(__name__).info("Index unavailable for %s (%s)", pack_id, type(exc).__name__)
        return None
    if (not isinstance(selector, dict) or selector.get("published") is not True
            or selector.get("pack_id") != pack_id or selector.get("pack_version") != "1.0.0"
            or selector.get("geometry_version") != "1.3.0"
            or not isinstance(selector.get("revision"), str) or not selector["revision"].strip()):
        return None
    pins = selector.get("objects")
    if not isinstance(pins, dict) or not selector.get("build_id") or not selector.get("citation"):
        return None
    for pin in [selector.get("global_manifest"), pins.get("source"), *(pins.get(k) for k in "0123456789abcdef")]:
        if not isinstance(pin, str) or not re.fullmatch(r"[0-9a-f]{64}", pin):
            return None
    return selector


def active(pack_id):
    """Return the exact selected index. Never infer publication from a pilot file."""
    if pack_id not in OWNERS:
        return None
    root = None
    if get_data_plane_mode() != "cloud":
        root = os.environ.get("DAEDALMAP_INDEX_ROOT")
        if not root:
            return None
    return _selection(pack_id, root, control_catalog_cache_epoch())


def _profile(key):
    if key == "currency_fx":
        return dict(
            name="Currency and exchange rates", provider="Unicode CLDR and ECB via Frankfurter",
            category="economics", tags=["finance", "currency", "exchange rates", "legal tender"],
            summary="Look up currencies for a country on one date or request one ECB reference rate. "
                    "States and districts inherit the country's currency choices.",
            reference="https://cldr.unicode.org/", terms="https://www.unicode.org/license.txt",
            license="Unicode License v3 for CLDR. ECB reference rates have separate terms.",
            guides=["https://frankfurter.dev/", "https://www.ecb.europa.eu/services/disclaimer/html/index.en.html"],
            metrics={
                "currency_code": dict(name="Dated currency code", value_type="string", unit="currency code",
                                      description="All applicable tender codes. No preferred currency is assumed."),
                "exchange_rate": dict(name="ECB reference rate", value_type="number", unit="quote units per base unit",
                                      description="One pair on the requested date or the closest earlier published date. Report both dates if they differ.")},
            time={"granularity": "daily"}, filters={"region_ids": ["CAN"], "time": {"value": "2024-01-05"}},
            fields=["base", "currency"], rules=[
                "Use filters.time.value in YYYY-MM-DD format. Omit equals for currency_code. Currency availability does not guarantee an ECB quote.",
                "For exchange_rate set filters.equals.currency to a listed code. filters.equals.base defaults to USD. Set filters.time.fallback to exact to require that date."],
            results={"remote_fetch": "Dated currency choices or one exchange rate as of the requested date."})
    if key == "global_building_atlas":
        return dict(
            name="GlobalBuildingAtlas building files", provider="GlobalBuildingAtlas",
            category="built environment", tags=["buildings", "building footprints", "infrastructure"],
            summary="Download links only. Hugging Face hosts 5° × 5° GeoJSON tiles in the ODbL footprint subset. "
                    "Allow several GB and a local GIS boundary for clipping. No building features, heights or counts are returned.",
            reference="https://huggingface.co/datasets/zhu-xlab/GBA.ODbLPolygon",
            terms="https://github.com/zhu-xlab/GlobalBuildingAtlas#license-notice",
            license="ODbL 1.0 polygon subset only", guides=[],
            metrics={"building_files": dict(name="Candidate building files", value_type="string", unit="file",
                                          description="Provider URLs and transfer estimates for candidate tiles.")},
            time={"granularity": "snapshot"}, filters={"region_ids": ["USA-CO"]}, fields=[],
            rules=["Omit time. Check next_step.total_transfer_bytes before downloading. Page through next_step.items "
                   "using next_offset as offset. Exact reproduction requires separate Global Full access. "
                   "For your own clip, verify that the tiles cover your boundary."],
            results={"remote_handoff": "Candidate files and filtering instructions. Missing coverage is not a zero count."})
    return dict(
        name="CMIP6 climate projections", provider="NCAR CESM2 via Pangeo",
        category="climate", tags=["climate models", "projections", "CMIP6", "temperature", "ScenarioMIP"],
        summary="Projection plan only. Read tas (near-surface temperature in K) from the external CESM2 Zarr "
                "store for one YYYY-MM and scenario (ssp245 or ssp585). No temperature values or regional weights are returned.",
        reference="https://pangeo-data.github.io/pangeo-cmip6-cloud/",
        terms="https://pcmdi.llnl.gov/CMIP6/TermsOfUse", license="CMIP6 model-specific terms and citation requirements",
        guides=[], metrics={"tas": dict(name="Projected near-surface air temperature", unit="K", value_type="number",
                                        description="Monthly mean air temperature on the native CESM2 grid. Handoff only.")},
        time={"start": "2015-01", "end": "2100-12", "granularity": "monthly"},
        filters={"region_ids": ["USA-CO"], "time": {"value": "2050-03"}, "equals": {"scenario": "ssp245"}},
        fields=["scenario"], rules=["Set filters.time.value to YYYY-MM and filters.equals.scenario to ssp245 or ssp585.",
                                    "Read cell indexes from next_step.items. The model member is r1i1p1f1, table Amon, grid gn. These are projections."],
        results={"remote_handoff": "Native cell indexes and instructions for retrieving modeled values."})


def public_citation(key, selector):
    """First-release selectors share a private rights decision across both fields."""
    if selector.get("license") != selector.get("citation"):
        return selector["citation"]
    return {
        "currency_fx": "Unicode CLDR 49 currency data and European Central Bank reference rates via Frankfurter.",
        "global_building_atlas": "Zhu et al., GlobalBuildingAtlas, GBA.ODbLPolygon subset (ODbL 1.0).",
        "cmip6": "NCAR CESM2, CMIP6 ScenarioMIP, monthly near-surface air temperature via Pangeo.",
    }[key]


def _records(key, selector):
    profile = _profile(key)
    metrics = profile["metrics"]
    execution = EXECUTION[key]
    for code, metric in metrics.items():
        metric["execution_type"] = execution
        metric["retrieval_mode"] = ("index_only" if execution != "remote_fetch"
                                    else "local_lookup" if code == "currency_code" else "remote_fetch")
        metric["filterable_fields"] = ["loc_id", *([] if code == "currency_code" else profile["fields"])]
        metric["equals_fields"] = metric["filterable_fields"][1:]
    page_size = BUILDING_PAGE_SIZE if key == "global_building_atlas" else 50
    sample = dict(pack_id=key, source_id=key, metrics=[next(iter(metrics))], filters=profile["filters"], limit=page_size)
    examples = [sample]
    if key == "currency_fx":
        examples.append(dict(sample, metrics=["exchange_rate"],
                             filters=dict(profile["filters"], equals={"currency": "CAD", "base": "USD"})))
    spines = [dict(scope="GLOBAL", family_id="administrative", admin_levels=[0, 1, 2],
                   geometry_release=selector["geometry_version"])]
    release = selector.get("source_release") or selector["revision"]
    reference = selector.get("source_url") or profile["reference"]
    license_name = profile["license"] if selector.get("license") == selector["citation"] else (selector.get("license") or profile["license"])
    citation = public_citation(key, selector)
    if not isinstance(citation, dict):
        citation = {"text": citation, "url": reference}
    limits = dict(max_regions=1, max_metrics=1, max_rows=100, runtime_max_rows=100, default_rows=page_size,
                  pagination="Repeat the selection with next_offset as offset when truncated.")
    if key == "currency_fx":
        limits.update(max_days=1, max_requests=1)
    elif key == "cmip6":
        limits.update(max_months=1)
    remote = dict(execution_type=execution, summary=profile["summary"], limits=limits, source_release=release,
                  loc_id_coverage=spines, geographic_methods=["direct", "verified_alias"], descendants=False,
                  geographic_binding=COMMON, results=profile["results"], metrics=metrics,
                  provider_guides=[reference, profile["terms"], *profile["guides"]])
    pack = dict(pack_id=key, pack_name=profile["name"], title=profile["name"], pack_version=selector["pack_version"],
                source_ids=[key], source_count=1, metric_ids=list(metrics), metric_count=len(metrics),
                description=profile["summary"], provider=profile["provider"], category=profile["category"],
                topic_tags=profile["tags"], keywords=profile["tags"], catalog_surfaces=["api", "mcp"],
                access_mode="remote", execution_type=execution, access_label="Index Bridge", bridge_type="remote_data", delivery="remote",
                runtime_status="configured", source_release=release, recommended_tool="get_data",
                downloadable_available=False, download_available=False, source_url=reference,
                citation=citation, license=license_name, attribution_text=citation.get("text") or profile["provider"],
                material_policy=dict(citation=citation, attribution=citation, license=dict(name=license_name, url=profile["terms"]),
                                     hosted_access=dict(publication_ready=True, maximum_lane="free")),
                product_policy=dict(pricing="free", query_profile="standard_data"),
                scope="global", scopes=["GLOBAL"], geographic_levels=[0, 1, 2],
                geographic_coverage=dict(type="global", basis="crosswalk", indexed_spines=spines),
                temporal_coverage=profile["time"], remote_access=remote, example_queries=examples,
                quick_start=dict(first_query_template=sample, important_rules=[COMMON, *profile["rules"]]))
    source = dict(pack, source_id=key, source_name=pack["pack_name"], metrics=metrics,
                  filterable_fields=["loc_id"] if key == "currency_fx" else ["loc_id", *profile["fields"]], time_granularity=profile["time"]["granularity"])
    return pack, source


def add_remote_catalog(catalog):
    packs = list(catalog.get("packs") or [])
    sources = list(catalog.get("sources") or [])
    existing = {p.get("pack_id") for p in packs} | {s.get("source_id") for s in sources}
    for key in OWNERS:
        if key in existing:
            continue
        selector = active(key)
        if selector is not None:
            pack, source = _records(key, selector)
            packs.append(pack)
            sources.append(source)
    if len(packs) == len(catalog.get("packs") or []):
        return catalog
    return dict(catalog, packs=packs, sources=sources, pack_count=len(packs),
                total_packs=len(packs), total_sources=len(sources))
