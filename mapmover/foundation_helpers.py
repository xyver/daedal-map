"""
Shared runtime-owned helper/foundation loaders.

This module centralizes access to small always-available helper assets that should
not be modeled as pack-owned data. Explore is the first lane to formalize onto this
surface, but the intent is that Ops can reuse the same helpers with its own access
patterns later.
"""

from __future__ import annotations

import json
import logging
from io import BytesIO
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from .duckdb_helpers import is_cloud_mode, parquet_columns, path_to_uri, run_df
from .paths import COUNTRIES_DIR, COUNTRY_GEOMETRY_DIR, DATA_ROOT, GEOMETRY_DIR
from .runtime.explainer_response import build_explainer_response, looks_like_explainer_question
from .runtime.geometry_storage_layout import (
    global_admin0_display_path_from_geometry_root,
    global_admin0_display_relative,
    global_admin0_exact_path_from_geometry_root,
    global_admin0_exact_relative,
)
from .runtime.read_posture import prefer_local_geometry_reads
from .runtime.result_cap import (
    apply_runtime_feature_cap_to_payload,
    apply_runtime_result_cap,
    merge_cap_info,
)
from .runtime.published_artifacts import read_artifact_bytes, read_artifact_json
from .runtime_config import force_remote_data_reads

logger = logging.getLogger("mapmover")

REFERENCE_DIR = Path(__file__).parent / "reference"

FOUNDATION_HELPER_REGISTRY = {
    "reference_json": [
        "admin_levels.json",
        "country_aliases.json",
        "disaster_links.json",
        "disasters.json",
        "iso_codes.json",
        "query_synonyms.json",
        "stopwords.json",
        "water_body_codes.json",
        "usa/usa_admin.json",
    ],
    "country_crosswalks": "geometry/countries/{ISO3}/crosswalk.json",
    "country_json_assets": "countries/{ISO3}/{filename}",
    "global_country_geometry": {
        "display": global_admin0_display_relative(),
        "full": global_admin0_exact_relative(),
    },
    "world_factbook_static": "global/world_factbook_static/all_countries.parquet",
    "orchestrator_specs": "mapmover/orchestrator_specs.py",
    "runtime_result_cap": "mapmover/runtime/result_cap.py",
    "runtime_explainer_response": "mapmover/runtime/explainer_response.py",
    "mode_profiles": {
        "explore": [
            "reference_json",
            "country_crosswalks",
            "global_country_geometry",
            "world_factbook_static",
            "orchestrator_specs",
            "runtime_result_cap",
            "runtime_explainer_response",
        ],
        "ops": [
            "orchestrator_specs",
            "runtime_result_cap",
            "runtime_explainer_response",
        ],
    },
}

_REFERENCE_JSON_CACHE: dict[str, Any] = {}
_COUNTRY_CROSSWALK_CACHE: dict[tuple[str, str], dict | None] = {}
_COUNTRY_JSON_ASSET_CACHE: dict[tuple[str, str, str], Any] = {}
_GLOBAL_COUNTRIES_CACHE = None
_GLOBAL_COUNTRY_NAMES_CACHE = None
_GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE = None
_WORLD_FACTBOOK_STATIC_CACHE = None


def clear_foundation_helper_cache() -> None:
    """Clear helper frames whose backing lane can change in local QA."""
    global _GLOBAL_COUNTRIES_CACHE, _WORLD_FACTBOOK_STATIC_CACHE
    global _GLOBAL_COUNTRY_NAMES_CACHE, _GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE
    _REFERENCE_JSON_CACHE.clear()
    _COUNTRY_CROSSWALK_CACHE.clear()
    _COUNTRY_JSON_ASSET_CACHE.clear()
    _GLOBAL_COUNTRIES_CACHE = None
    _GLOBAL_COUNTRY_NAMES_CACHE = None
    _GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE = None
    _WORLD_FACTBOOK_STATIC_CACHE = None


# One read ladder for every runtime-owned geometry helper artifact. These
# artifacts have to agree with each other - the Admin0 Display bank, the exact
# Admin0 bank, and the per-country crosswalks all describe the same universe -
# so they must not each decide independently which lane to read. The ladder was
# written out by hand in three places and only one of them stated the
# local-verification rule, which is how the lanes drift apart.
#
# Order, strongest first:
#
#   1. localhost explicitly selected strict cloud reads, so ignore local files;
#   2. the local artifact exists, so use it;
#   3. local verification posture (DEPLOYMENT=local + STORAGE_MODE=local), which
#      must never reach the network for a missing artifact;
#   4. cloud mode, so read the published lane;
#   5. nothing to read.
#
# Step 3 cannot fire while step 4 would have succeeded, because
# `prefer_local_geometry_reads()` is false whenever the data plane is cloud. It
# is stated anyway so the posture is visible at the seam instead of implied.
READ_LOCAL = "local"
READ_REMOTE = "remote"
READ_UNAVAILABLE = "unavailable"


def resolve_artifact_read(local_path: Path) -> str:
    """Return which lane a runtime helper artifact should be read from."""
    forced_remote = force_remote_data_reads()
    if forced_remote and is_cloud_mode():
        return READ_REMOTE
    if not forced_remote and local_path.exists():
        return READ_LOCAL
    if prefer_local_geometry_reads():
        return READ_UNAVAILABLE
    if is_cloud_mode():
        return READ_REMOTE
    return READ_UNAVAILABLE


def _parquet_accessible(path: Path) -> bool:
    """Returns True if a parquet file exists locally or is accessible via S3/DuckDB."""
    if not is_cloud_mode():
        return path.exists()
    try:
        cols = parquet_columns(path)
        return bool(cols)
    except Exception:
        return False


def load_reference_json(relative_path: str | Path) -> Any:
    """
    Load a JSON helper asset from the shared runtime reference directory.

    `relative_path` may be a simple filename like `iso_codes.json`, a nested path such as
    `usa/usa_admin.json`, or an absolute Path for compatibility with older callers.
    """
    path = relative_path if isinstance(relative_path, Path) else Path(relative_path)
    if not path.is_absolute():
        path = REFERENCE_DIR / path
    cache_key = str(path.resolve()) if path.exists() else str(path)
    if cache_key in _REFERENCE_JSON_CACHE:
        return _REFERENCE_JSON_CACHE[cache_key]
    if not path.exists():
        _REFERENCE_JSON_CACHE[cache_key] = None
        return None
    try:
        with open(path, encoding="utf-8-sig") as f:
            data = json.load(f)
        _REFERENCE_JSON_CACHE[cache_key] = data
        return data
    except Exception as e:
        logger.warning(f"Failed to load reference helper {path}: {e}")
        _REFERENCE_JSON_CACHE[cache_key] = None
        return None


def load_reference_dict(relative_path: str | Path) -> dict | None:
    """Load a reference helper asset and return it only when it is a dict."""
    data = load_reference_json(relative_path)
    return data if isinstance(data, dict) else None


def load_runtime_result_cap_helpers() -> dict[str, Any]:
    """Return the shared runtime cap helpers."""
    return {
        "apply_runtime_result_cap": apply_runtime_result_cap,
        "apply_runtime_feature_cap_to_payload": apply_runtime_feature_cap_to_payload,
        "merge_cap_info": merge_cap_info,
    }


def load_runtime_explainer_helpers() -> dict[str, Any]:
    """Return the shared explainer helpers."""
    return {
        "looks_like_explainer_question": looks_like_explainer_question,
        "build_explainer_response": build_explainer_response,
    }


def load_country_crosswalk(iso3: str) -> dict | None:
    """Load a country crosswalk from the shared runtime helper layer."""
    iso3 = (iso3 or "").upper()
    if not iso3:
        return None
    read_mode = "local" if prefer_local_geometry_reads() else "runtime"
    cache_key = (iso3, read_mode)
    if cache_key in _COUNTRY_CROSSWALK_CACHE:
        return _COUNTRY_CROSSWALK_CACHE[cache_key]

    crosswalk_path = COUNTRY_GEOMETRY_DIR / iso3 / "crosswalk.json"
    lane = resolve_artifact_read(crosswalk_path)
    if lane == READ_LOCAL:
        try:
            with open(crosswalk_path, "r", encoding="utf-8-sig") as f:
                data = json.load(f)
            _COUNTRY_CROSSWALK_CACHE[cache_key] = data
            return data
        except Exception as e:
            logger.warning(f"Failed to load crosswalk for {iso3}: {e}")
            _COUNTRY_CROSSWALK_CACHE[cache_key] = None
            return None

    if lane == READ_REMOTE:
        try:
            data = read_artifact_json(f"geometry/countries/{iso3}/crosswalk.json", lane="published")
            _COUNTRY_CROSSWALK_CACHE[cache_key] = data
            return data
        except Exception as e:
            logger.warning(f"Failed to load crosswalk for {iso3} from cloud storage: {e}")

    _COUNTRY_CROSSWALK_CACHE[cache_key] = None
    return None


def load_country_json_asset(iso3: str, filename: str) -> Any:
    """Load a country-owned JSON asset from `countries/{ISO3}/`."""
    iso3 = (iso3 or "").upper()
    filename = str(filename or "").strip()
    if not iso3 or not filename:
        return None

    read_mode = "local" if prefer_local_geometry_reads() else "runtime"
    cache_key = (iso3, filename, read_mode)
    if cache_key in _COUNTRY_JSON_ASSET_CACHE:
        return _COUNTRY_JSON_ASSET_CACHE[cache_key]

    asset_path = COUNTRIES_DIR / iso3 / filename
    lane = resolve_artifact_read(asset_path)
    if lane == READ_LOCAL:
        try:
            with open(asset_path, "r", encoding="utf-8-sig") as f:
                data = json.load(f)
            _COUNTRY_JSON_ASSET_CACHE[cache_key] = data
            return data
        except Exception as e:
            logger.warning("Failed to load country asset %s/%s: %s", iso3, filename, e)
            _COUNTRY_JSON_ASSET_CACHE[cache_key] = None
            return None

    if lane == READ_REMOTE:
        try:
            data = read_artifact_json(f"countries/{iso3}/{filename}", lane="published")
            _COUNTRY_JSON_ASSET_CACHE[cache_key] = data
            return data
        except Exception as e:
            logger.warning("Failed to load country asset %s/%s from cloud storage: %s", iso3, filename, e)

    _COUNTRY_JSON_ASSET_CACHE[cache_key] = None
    return None


def _admin0_exact_source():
    """Return (source, label) for the exact Admin0 bank on the active read lane, or (None, None)."""
    remote_path = global_admin0_exact_relative()
    full_file = global_admin0_exact_path_from_geometry_root(
        GEOMETRY_DIR, cloud_mode=is_cloud_mode(),
    )
    lane = resolve_artifact_read(full_file)
    if lane == READ_LOCAL:
        return full_file, str(full_file)
    if lane == READ_REMOTE:
        return BytesIO(read_artifact_bytes(remote_path, lane="published")), remote_path
    return None, None


def load_global_countries_frame():
    """Load the exact global country geometry used by query paths.

    ``geometry`` holds the raw WKB bytes of the exact polygon. Nothing is
    converted at load: point containment decodes only the bbox-shortlisted
    rows through the geometry spine, which accepts WKB directly.
    """
    global _GLOBAL_COUNTRIES_CACHE
    if _GLOBAL_COUNTRIES_CACHE is not None:
        return _GLOBAL_COUNTRIES_CACHE

    try:
        source, label = _admin0_exact_source()
        if source is not None:
            frame = _read_all_columns(source)
            if "geometry" not in frame.columns and "geometry_wkb" in frame.columns:
                frame = frame.rename(columns={"geometry_wkb": "geometry"})
                frame["parent_id"] = "WORLD"
                frame["admin_level"] = 0
                frame["type"] = "admin"
                frame["code"] = frame["loc_id"]
                frame["iso_a3"] = frame["loc_id"]
                frame["has_polygon"] = frame["geometry"].notna()
            _GLOBAL_COUNTRIES_CACHE = frame
            logger.info("Loaded %d countries from %s", len(frame), label)
            return _GLOBAL_COUNTRIES_CACHE
    except Exception as e:
        logger.warning("Failed to load exact Admin0 geometry: %s", e)

    logger.warning("Full Admin0 geometry is unavailable")
    return None


def load_global_country_names():
    """Load loc_id and name for every exact Admin0 row without reading geometry.

    The name standardizer builds its country tables from this two-column read;
    the 147 MB exact bank's geometry column is never touched.
    """
    global _GLOBAL_COUNTRY_NAMES_CACHE
    if _GLOBAL_COUNTRY_NAMES_CACHE is not None:
        return _GLOBAL_COUNTRY_NAMES_CACHE
    try:
        source, label = _admin0_exact_source()
        if source is not None:
            frame = pd.read_parquet(source, columns=["loc_id", "name"])
            _GLOBAL_COUNTRY_NAMES_CACHE = frame
            logger.info("Loaded %d country names from %s", len(frame), label)
            return frame
    except Exception as e:
        logger.warning("Failed to load Admin0 names: %s", e)
    return None


def _admin0_display_source():
    """Return (source, label) for the Admin0 Display bank on the active read lane, or (None, None)."""
    remote_path = global_admin0_display_relative()
    display_file = global_admin0_display_path_from_geometry_root(
        GEOMETRY_DIR, cloud_mode=is_cloud_mode(),
    )
    lane = resolve_artifact_read(display_file)
    if lane == READ_LOCAL:
        return display_file, str(display_file)
    if lane == READ_REMOTE:
        return BytesIO(read_artifact_bytes(remote_path, lane="published")), remote_path
    return None, None


def load_global_country_display_metadata():
    """Load every Admin0 Display column except ``geometry``, cached.

    Most Display consumers read names, ids, bboxes, or counts and never a
    polygon. Callers that need shapes fetch only their rows through
    ``load_global_country_display_geometry``.
    """
    global _GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE
    if _GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE is not None:
        return _GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE
    try:
        source, label = _admin0_display_source()
        if source is not None:
            columns = [name for name in pq.read_schema(source).names if name != "geometry"]
            if hasattr(source, "seek"):
                source.seek(0)
            _GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE = pd.read_parquet(source, columns=columns)
            logger.info(
                "Loaded %d Admin0 Display metadata rows from %s",
                len(_GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE), label,
            )
            return _GLOBAL_COUNTRY_DISPLAY_METADATA_CACHE
    except Exception as e:
        logger.warning("Failed to load Admin0 Display metadata: %s", e)
    logger.warning("Admin0 Display bootstrap unavailable")
    return None


def load_global_country_display_geometry(loc_ids=None):
    """Return loc_id and the Display ``geometry`` GeoJSON string for chosen rows.

    ``loc_ids=None`` returns every row. The geometry column is read from the
    Display artifact on each call and is not cached.
    """
    try:
        source, _label = _admin0_display_source()
        if source is None:
            return None
        filters = None
        if loc_ids is not None:
            filters = [("loc_id", "in", sorted({str(item) for item in loc_ids}))]
        return pd.read_parquet(source, columns=["loc_id", "geometry"], filters=filters)
    except Exception as e:
        logger.warning("Failed to load Admin0 Display geometry: %s", e)
        return None


#: The only factbook fields read repo-wide (geometry_handlers location info).
_FACTBOOK_COLUMNS = ("loc_id", "capital_name", "area_total_sq_km", "coastline_km")


def _read_all_columns(source) -> pd.DataFrame:
    """Read a parquet source naming every schema column explicitly.

    The remaining whole-frame Admin0 caches serve consumers that need every
    column, so the whole schema is named explicitly.
    """
    if hasattr(source, "seek"):
        source.seek(0)
    columns = list(pq.read_schema(source).names)
    if hasattr(source, "seek"):
        source.seek(0)
    return pd.read_parquet(source, columns=columns)


def load_world_factbook_static_frame():
    """Load the shared static country-context helper parquet."""
    global _WORLD_FACTBOOK_STATIC_CACHE
    if _WORLD_FACTBOOK_STATIC_CACHE is not None:
        return _WORLD_FACTBOOK_STATIC_CACHE

    factbook_file = DATA_ROOT / "global" / "world_factbook_static" / "all_countries.parquet"
    if not _parquet_accessible(factbook_file):
        logger.warning("world_factbook_static parquet not accessible at %s", factbook_file)
        return None

    try:
        if is_cloud_mode():
            factbook_columns = [
                name for name in _FACTBOOK_COLUMNS if name in parquet_columns(factbook_file)
            ]
            _WORLD_FACTBOOK_STATIC_CACHE = run_df(
                f"SELECT {', '.join(factbook_columns)} FROM read_parquet(?)",
                [path_to_uri(factbook_file)],
            )
        else:
            available = set(pq.read_schema(factbook_file).names)
            _WORLD_FACTBOOK_STATIC_CACHE = pd.read_parquet(
                factbook_file, columns=[name for name in _FACTBOOK_COLUMNS if name in available],
            )
        logger.info("Loaded %d rows from world_factbook_static", len(_WORLD_FACTBOOK_STATIC_CACHE))
        return _WORLD_FACTBOOK_STATIC_CACHE
    except Exception as e:
        logger.warning("Error loading world_factbook_static parquet: %s", e)
        return None


