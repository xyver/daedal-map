"""Catalog-backed event identification and named event search."""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from contracts.disaster_results import EVENT_TYPES
from mapmover.catalog_surface import catalog_surface_scope
from mapmover.data_loading import get_source_path, load_catalog, load_source_metadata
from mapmover.duckdb_helpers import is_cloud_mode
from mapmover.execution.event_loading import resolve_event_parquet_path_for_source
from mapmover.logging_analytics import logger
from mapmover.paths import GLOBAL_DIR
from mapmover.queries.events import select_named_events

EXACT_EVENT_SOURCE_OVERRIDES = {
    "earthquakes_events": {
        "id_fields": ("event_id",),
        "metadata_source_id": "earthquakes_events",
        "parquet_path": GLOBAL_DIR / "disasters/earthquakes/events.parquet",
    },
    "hurricanes": {
        "id_fields": ("storm_id", "event_id"),
        "parquet_path": GLOBAL_DIR / "disasters/hurricanes/events.parquet",
    },
    "volcanoes_events": {
        "id_fields": ("event_id",),
        "metadata_source_id": "volcanoes_events",
        "parquet_path": GLOBAL_DIR / "disasters/volcanoes/events.parquet",
    },
    "tsunamis_events": {
        "id_fields": ("event_id",),
        "metadata_source_id": "tsunamis_events",
        "parquet_path": GLOBAL_DIR / "disasters/tsunamis/events.parquet",
    },
    "global_fire_atlas": {
        "id_fields": ("loc_id", "event_id"),
        "metadata_source_id": "global_fire_atlas",
        "parquet_path": GLOBAL_DIR / "disasters/wildfires/events.parquet",
    },
    "wildfires_usa": {
        "id_fields": ("loc_id", "event_id"),
        "metadata_source_id": "wildfires_usa",
        "parquet_path": GLOBAL_DIR / "disasters/wildfires/sources/usa/fires_enriched.parquet",
    },
    "can_wildfires": {
        "id_fields": ("loc_id", "event_id"),
        "metadata_source_id": "can_wildfires",
        "parquet_path": GLOBAL_DIR / "disasters/wildfires/sources/can/fires_enriched.parquet",
    },
    "tornadoes": {"id_fields": ("event_id",), "parquet_path": GLOBAL_DIR / "disasters/tornadoes/events.parquet"},
    "floods": {"id_fields": ("event_id",), "parquet_path": GLOBAL_DIR / "disasters/floods/events.parquet"},
    "landslides": {"id_fields": ("event_id",), "parquet_path": GLOBAL_DIR / "disasters/landslides/events.parquet"},
    "drought": {"id_fields": ("event_id",), "parquet_path": GLOBAL_DIR / "disasters/drought/events.parquet"},
}
EVENT_SEARCH_SOURCE_OVERRIDES = {
    "hurricanes": {"name_fields": ("name",), "country_field": None},
    "volcanoes_events": {"name_fields": ("volcano_name",), "country_field": "country"},
    "wildfires_usa": {"name_fields": ("fire_name",), "country_field": None},
    "can_wildfires": {"name_fields": ("fire_name",), "country_field": None},
}
EXACT_EVENT_ID_RULES = [
    {"regex": re.compile(r"-TSUN-", re.IGNORECASE), "packs": ("tsunamis",), "strict": True},
    {"regex": re.compile(r"-FIRE-", re.IGNORECASE), "packs": ("wildfires",), "strict": True},
    {"regex": re.compile(r"^ts\d{4,}$", re.IGNORECASE), "packs": ("tsunamis",), "strict": True},
    {"regex": re.compile(r"^ve\d{4,}$", re.IGNORECASE), "packs": ("volcanoes",), "strict": True},
    {"regex": re.compile(r"^(?:dfo|gfd)-\d+$", re.IGNORECASE), "packs": ("floods",), "strict": True},
    {"regex": re.compile(r"^\d{7}[ns]\d{5}$", re.IGNORECASE), "packs": ("hurricanes",), "strict": True},
    {"regex": re.compile(r"^can-\d+$", re.IGNORECASE), "packs": ("tornadoes",), "strict": True},
    {"regex": re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE), "packs": ("wildfires",), "strict": True},
    {"regex": re.compile(r"^[A-Z]{2}\d{17,20}$", re.IGNORECASE), "packs": ("wildfires",), "strict": True},
    {"regex": re.compile(r"^[A-Z]{2}(?:-[A-Z]{2})?-\d{4}-[A-Za-z0-9-]+$", re.IGNORECASE), "packs": ("wildfires",), "strict": True},
    {"regex": re.compile(r"(?:-torn-|tornado)", re.IGNORECASE), "packs": ("tornadoes",), "strict": True},
    {"regex": re.compile(r"^(?:us|ak|at|av|ci|hv|mb|nc|nm|nn|pr|pt|se|tx|uu|uw)[a-z0-9._-]{3,}$", re.IGNORECASE), "packs": ("earthquakes",), "strict": True},
    {"regex": re.compile(r"^(?:iscgem|iscgemsup|rusms|noaa-sig|gcmtc|gcmtb|official|cent|ld|eqh|cdmg|aacse|ismpkansas|ok|snm|wes|flag|ew|ott)", re.IGNORECASE), "packs": ("earthquakes",), "strict": True},
    {"regex": re.compile(r"(?:irwin|mtbs|-fire-)", re.IGNORECASE), "packs": ("wildfires",), "strict": True},
]


def _load_exact_event_catalog() -> dict:
    """Load the published API surface used by the exact-event API.

    Exact-event resolution is an API operation, even when it is reached from
    an Explore URL.  Using the request's default Explore catalog surface here
    incorrectly hides API/MCP-only event sources before their Parquets can be
    queried.
    """
    with catalog_surface_scope("api"):
        catalog = load_catalog() or {}
    return catalog if isinstance(catalog, dict) else {}


def _classify_exact_event_identifier(identifier_value: str) -> tuple[list[str], bool]:
    normalized = str(identifier_value or "").strip()
    if not normalized:
        return [], False

    for rule in EXACT_EVENT_ID_RULES:
        if rule["regex"].search(normalized):
            return list(rule["packs"]), bool(rule["strict"])

    if normalized.isdigit():
        return ["tornadoes", "wildfires"], False

    return ["wildfires"], False


def _catalog_event_sources_for_pack(pack_id: str, *, catalog: dict | None = None) -> list[dict]:
    normalized_pack_id = str(pack_id or "").strip().lower()
    if not normalized_pack_id:
        return []

    if catalog is None:
        catalog = _load_exact_event_catalog()
    candidates: list[dict] = []
    for source in catalog.get("sources", []):
        if not isinstance(source, dict):
            continue
        if str(source.get("pack_id") or "").strip().lower() != normalized_pack_id:
            continue
        if str(source.get("data_type") or "").strip().lower() != "events":
            continue

        source_id = str(source.get("source_id") or "").strip()
        if not source_id:
            continue

        override = EXACT_EVENT_SOURCE_OVERRIDES.get(source_id, {})
        path_text = str(source.get("path") or "").strip()
        path_parts = Path(path_text).parts if path_text else ()
        normalized_path = path_text.replace("\\", "/")
        event_type = str(
            source.get("event_type")
            or override.get("event_type")
            or EVENT_TYPES.get(normalized_pack_id)
            or normalized_pack_id.removesuffix("s")
        ).strip().lower()

        candidate = {
            "pack_id": normalized_pack_id,
            "source_id": source_id,
            "event_type": event_type,
            "id_fields": tuple(override.get("id_fields") or ("event_id",)),
            "metadata_source_id": str(override.get("metadata_source_id") or source_id).strip(),
            "_path_depth": len(path_parts) if path_parts else 999,
            "_normalized_path": normalized_path,
        }
        if override.get("parquet_path") and not normalized_path.startswith(("data/releases/", "data/sources/")):
            candidate["parquet_path"] = override["parquet_path"]
        candidates.append(candidate)

    candidates.sort(
        key=lambda entry: (
            0 if "/sources/" not in str(entry.get("_normalized_path") or "") else 1,
            int(entry.get("_path_depth") or 999),
            str(entry.get("source_id") or ""),
        )
    )
    return candidates


def _wildfire_exact_source_priority(identifier_value: str, source_id: str) -> int:
    normalized = str(identifier_value or "").strip()
    normalized_source = str(source_id or "").strip().lower()
    if not normalized or normalized_source not in {"global_fire_atlas", "wildfires_usa", "can_wildfires"}:
        return 50

    if re.match(r"^[A-Z]{2}\d{17,20}$", normalized, re.IGNORECASE):
        if normalized_source == "wildfires_usa":
            return 0
        if normalized_source == "can_wildfires":
            return 1
        return 2

    if re.match(r"^[A-Z]{2}(?:-[A-Z]{2})?-\d{4}-[A-Za-z0-9-]+$", normalized, re.IGNORECASE):
        if normalized_source == "can_wildfires":
            return 0
        if normalized_source == "wildfires_usa":
            return 1
        return 2

    if re.search(r"(?:irwin|mtbs)", normalized, re.IGNORECASE):
        if normalized_source == "wildfires_usa":
            return 0
        return 1 if normalized_source == "global_fire_atlas" else 2

    if re.search(r"-fire-", normalized, re.IGNORECASE):
        if normalized_source in {"wildfires_usa", "can_wildfires"}:
            return 0
        return 2

    return 50


def _sort_exact_event_candidates(candidates: list[dict], identifier_value: str = "") -> list[dict]:
    normalized_identifier = str(identifier_value or "").strip()
    if not normalized_identifier:
        return candidates

    def _sort_key(entry: dict):
        pack_id = str(entry.get("pack_id") or "").strip().lower()
        source_id = str(entry.get("source_id") or "").strip()
        if pack_id == "wildfires":
            return (
                0,
                # Unqualified exact lookups keep the native observation as the default.
                source_id == "wildfire_reviewed_events",
                _wildfire_exact_source_priority(normalized_identifier, source_id),
                0 if "/sources/" in str(entry.get("_normalized_path") or "") else 1,
                int(entry.get("_path_depth") or 999),
                str(source_id),
            )
        return (
            1,
            0 if "/sources/" not in str(entry.get("_normalized_path") or "") else 1,
            int(entry.get("_path_depth") or 999),
            str(source_id),
        )

    return sorted(candidates, key=_sort_key)


def _get_exact_event_candidates(pack_id: str | None = None, identifier_value: str = "") -> list[dict]:
    if pack_id:
        return _sort_exact_event_candidates(
            _catalog_event_sources_for_pack(pack_id),
            identifier_value=identifier_value,
        )

    catalog = _load_exact_event_catalog()
    pack_ids: list[str] = []
    seen_pack_ids: set[str] = set()
    for source in catalog.get("sources", []):
        if not isinstance(source, dict):
            continue
        if str(source.get("data_type") or "").strip().lower() != "events":
            continue
        candidate_pack_id = str(source.get("pack_id") or "").strip().lower()
        if not candidate_pack_id or candidate_pack_id in seen_pack_ids:
            continue
        seen_pack_ids.add(candidate_pack_id)
        pack_ids.append(candidate_pack_id)

    candidates: list[dict] = []
    for candidate_pack_id in pack_ids:
        candidates.extend(_catalog_event_sources_for_pack(candidate_pack_id, catalog=catalog))
    return _sort_exact_event_candidates(candidates, identifier_value=identifier_value)


def _resolve_exact_event_parquet(source_id: str):
    return resolve_event_parquet_path_for_source(
        source_id,
        "events",
        get_source_path_func=get_source_path,
        load_source_metadata_func=load_source_metadata,
        is_cloud_mode_func=is_cloud_mode,
    )


def _resolve_exact_event_parquet_for_candidate(candidate: dict):
    direct_path = candidate.get("parquet_path")
    if direct_path:
        return Path(direct_path), {}
    with catalog_surface_scope("api"):
        return _resolve_exact_event_parquet(str(candidate.get("source_id") or ""))


def _normalize_event_search_text(value: str) -> str:
    text = str(value or "").strip().lower()
    if not text:
        return ""
    text = re.sub(r"[^\w\s-]", " ", text)
    text = re.sub(r"\bmount\b", "mt", text)
    text = re.sub(r"\bsaint\b", "st", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _build_event_search_variants(query_text: str) -> list[str]:
    normalized = _normalize_event_search_text(query_text)
    if not normalized:
        return []
    variants: list[str] = [normalized]
    removable_prefixes = (
        "show me ",
        "find ",
        "get ",
        "load ",
        "open ",
        "see ",
        "watch ",
        "monitor ",
        "track ",
        "the ",
    )
    changed = True
    while changed:
        changed = False
        latest = variants[-1]
        for prefix in removable_prefixes:
            if latest.startswith(prefix):
                next_variant = latest[len(prefix) :].strip()
                if next_variant and next_variant not in variants:
                    variants.append(next_variant)
                    changed = True
                    break

    stop_tokens = {
        "volcano",
        "volcanoes",
        "volcanos",
        "eruption",
        "eruptions",
        "hurricane",
        "hurricanes",
        "storm",
        "storms",
        "cyclone",
        "cyclones",
        "typhoon",
        "typhoons",
        "event",
        "events",
        "show",
        "me",
        "the",
        "in",
        "at",
        "for",
        "us",
        "usa",
        "united",
        "states",
    }
    trimmed_tokens = [
        token
        for token in variants[-1].split()
        if token not in stop_tokens
    ]
    if trimmed_tokens:
        trimmed = " ".join(trimmed_tokens).strip()
        if trimmed and trimmed not in variants:
            variants.append(trimmed)
    if variants[-1].startswith("mt "):
        no_mt = variants[-1][3:].strip()
        if no_mt and no_mt not in variants:
            variants.append(no_mt)
    return variants


def _name_search_overrides_for_candidate(candidate: dict) -> dict:
    return EVENT_SEARCH_SOURCE_OVERRIDES.get(str(candidate.get("source_id") or "").strip(), {})


def _search_named_event_candidates(
    query_text: str,
    *,
    pack_id: str | None = None,
    limit: int = 10,
) -> list[dict]:
    variants = _build_event_search_variants(query_text)
    if not variants:
        return []

    candidates = _get_exact_event_candidates(str(pack_id).strip().lower() if pack_id else None)
    results: list[dict] = []
    seen_keys: set[tuple[str, str]] = set()

    for candidate in candidates:
        overrides = _name_search_overrides_for_candidate(candidate)
        name_fields = tuple(overrides.get("name_fields") or ())
        if not name_fields:
            continue
        id_fields = tuple(candidate.get("id_fields") or ("event_id",))
        primary_id_field = str(id_fields[0] or "event_id").strip()

        parquet_path, _metadata = _resolve_exact_event_parquet_for_candidate(candidate)
        requested_columns: list[str] = list(dict.fromkeys(
            [primary_id_field, *name_fields, overrides.get("country_field"), "year", "timestamp"]
        ))
        requested_columns = [column for column in requested_columns if column]

        matches = pd.DataFrame()
        try:
            for variant in variants:
                variant_tokens = [token for token in variant.split() if token]
                if not variant_tokens:
                    continue
                matches = select_named_events(
                    parquet_path,
                    columns=requested_columns,
                    name_fields=name_fields,
                    tokens=variant_tokens,
                    limit=limit,
                )
                if not matches.empty:
                    break
        except Exception as exc:
            logger.warning("Named event search failed for %s: %s", candidate.get("source_id"), exc)
            continue
        if matches.empty:
            continue

        for _, row in matches.head(limit).iterrows():
            event_id = str(row.get(primary_id_field) or "").strip()
            if not event_id:
                continue
            key = (str(candidate.get("source_id") or ""), event_id)
            if key in seen_keys:
                continue
            seen_keys.add(key)

            label = ""
            for field in name_fields:
                field_value = str(row.get(field) or "").strip()
                if field_value:
                    label = field_value
                    break
            if not label:
                label = event_id

            result = {
                "pack_id": candidate.get("pack_id"),
                "source_id": candidate.get("source_id"),
                "event_type": candidate.get("event_type"),
                "event_id": event_id,
                "label": label,
            }
            country_field = overrides.get("country_field")
            if country_field and row.get(country_field) is not None and not pd.isna(row.get(country_field)):
                result["country"] = str(row.get(country_field)).strip()
            if row.get("year") is not None and not pd.isna(row.get("year")):
                result["year"] = int(row.get("year"))
            if row.get("timestamp") is not None and not pd.isna(row.get("timestamp")):
                result["timestamp"] = row.get("timestamp").isoformat()
            results.append(result)
            if len(results) >= limit:
                return results

    return results


def search_named_event_candidates(
    query_text: str,
    *,
    pack_id: str | None = None,
    limit: int = 10,
) -> list[dict]:
    return _search_named_event_candidates(query_text, pack_id=pack_id, limit=limit)
