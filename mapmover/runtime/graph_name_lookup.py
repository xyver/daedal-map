"""Resolve admin and place names through each country's selected geography.

Every country uses the same two sources, both selected by the geometry
catalog and read the same way in local and cloud mode:

- spine names (Admin 0 and below): the country's admitted Admin 0-3 query
  bank and selected named deep partitions, or the Global Baseline graph's Admin 0-2 identities where no country
  spine is adopted;
- place names: the country reference graph's name aliases in its city and
  urban-area alias partitions, selected by the partition index's family.

Names are matched on normalized keys computed by one SQL expression
(``queries.reference.name_key_sql``), so stored names and query text can never
be normalized differently. Each name yields a
plain key (case and accents removed) and a transliterated key (German umlauts
written as ae/oe/ue), so "Koeln", "Koln", and the umlaut spelling all match.
"""

from __future__ import annotations

import threading
import re
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable

import pyarrow as pa
import pyarrow.compute as pc

from ..queries import reference as queries
from ..foundation_helpers import load_reference_json
from . import reference_graph as graph
from .admin_spine_query import layout_available, layout_root
from .selected_discovery import present_admin_row, selected_discovery
from .admin_hierarchy import get_parent_loc_id
from .geography_reference import translate_geometry_id_to_local_id

PLACE_FAMILIES = ("place_or_municipality", "urban_or_metro_area")
PLACE_FAMILY_RANK = {family: rank for rank, family in enumerate(PLACE_FAMILIES)}
SPINE_MAX_LEVEL_ADOPTED = 3
SPINE_MAX_LEVEL_GLOBAL = 2

_SPINE_LOCK = threading.Lock()
_SPINE_CACHE: dict[tuple[str, str], pa.Table] = {}


@lru_cache(maxsize=4096)
def name_keys(text: str) -> dict[str, tuple[str, ...]]:
    """Return the exact and suffix-stripped match keys for one query text."""
    rows = [queries.name_match_keys(text) or ("", "", "", "")]
    forms = (load_reference_json("admin_levels.json") or {}).get("_place_name_forms", {})
    for short, long in forms.get("_default", {}).get("abbreviations", {}).items():
        for source, target in ((short, long), (long, short)):
            variant = re.sub(rf"^{re.escape(source)}\.?[\s-]+", target + " ", text, flags=re.IGNORECASE)
            if variant != text:
                rows.append(queries.name_match_keys(variant) or ("", "", "", ""))
    return {
        "exact": tuple(dict.fromkeys(key for row in rows for key in row[:2] if key)),
        "stripped": tuple(dict.fromkeys(key for row in rows for key in row[2:] if key)),
    }


@lru_cache(maxsize=1)
def admin_name_forms() -> dict[str, dict[str, list[str]]]:
    """Optional trailing descriptors, scoped to a country and administrative level."""
    return (load_reference_json("admin_levels.json") or {}).get("_admin_name_forms", {})


@lru_cache(maxsize=1)
def _admin_vocabulary():
    return load_reference_json("admin_levels.json") or {}


def admin_spelling(country: str, level: int, raw: str) -> str:
    """Recover only reviewed reversible encoding errors for lookup. Keep raw labels."""
    levels = _admin_vocabulary().get("_admin_utf8_as_latin1", {}).get(country, ())
    if level not in levels or not raw or raw.isascii():
        return raw
    try:
        return raw.encode("latin1").decode("utf8")
    except UnicodeError:
        return raw


def admin_variants(country: str, level: int, key: str) -> tuple[str, ...]:
    """Expand a normalized name only within the selected administrative level."""
    suffixes = admin_name_forms().get(country, {}).get(str(level), ())
    prefixes = _admin_vocabulary().get("_admin_name_prefixes", {}).get(country, {}).get(str(level), ())
    if not key or key in suffixes or key in prefixes:
        return ()
    return tuple(key.removesuffix(" " + suffix) if key.endswith(" " + suffix)
                 else key + " " + suffix for suffix in suffixes) + tuple(
        key.removeprefix(prefix + " ") if key.startswith(prefix + " ") else prefix + " " + key
        for prefix in prefixes)


def _spine_source(country: str) -> tuple[str, Callable[[], pa.Table], int] | None:
    """Return the catalog-selected shallow name source for one country.

    The first value is the stable published identity used as the cache key.
    The names and their read locations are loaded only when the table is built,
    because hosted read locations point into an evictable hydration cache.
    """
    root = graph.reference_graph_roots().get(country)
    manifest = graph._graph_json(root / "manifest.json") if root else None
    lookup = (manifest or {}).get("admin_name_lookup") or {}
    lookup_name = str(lookup.get("path") or "")
    lookup_hash = str((manifest or {}).get("output_hashes", {}).get(lookup_name) or "")
    bank = layout_root(country) / "admin_0_3.parquet" if layout_available(country) else None
    if root and lookup_name and lookup_hash:
        source = root / lookup_name
        try:
            relative = source.relative_to(graph.DATA_ROOT).as_posix()
        except ValueError:
            relative = source.as_posix()
        return (
            f"{root}:{lookup_name}:{lookup_hash}:{bank}",
            lambda: queries.admin_name_lookup_names(
                graph.published_partition_path(root, relative, lookup_hash),
                SPINE_MAX_LEVEL_ADOPTED,
                bank_path=bank,
            ),
            SPINE_MAX_LEVEL_ADOPTED,
        )
    if bank is not None:
        return (
            str(bank),
            lambda: queries.adopted_spine_names(bank, SPINE_MAX_LEVEL_ADOPTED),
            SPINE_MAX_LEVEL_ADOPTED,
        )
    global_root = graph.global_reference_graph_root()
    if not global_root:
        return None

    def load_global() -> pa.Table:
        paths = graph.table_paths_for_roots("identities", [global_root])
        if not paths:
            raise LookupError(f"Global Baseline identity partitions could not be resolved for {country}")
        from .global_admin_spine_policy import DISTRICT_HOLDS, admitted_admin_match
        table = queries.global_spine_names(paths, country, SPINE_MAX_LEVEL_GLOBAL)
        if any(product.startswith(country + "-") for product in DISTRICT_HOLDS):
            table = table.filter(pa.array([admitted_admin_match(key, level)
                for key, level in zip(table["loc_id"].to_pylist(), table["admin_level"].to_pylist())],
                type=pa.bool_()))
        return table

    return str(global_root), load_global, SPINE_MAX_LEVEL_GLOBAL


def _parallel_keys(table, country):
    """Build compact alternatives once for the selected name table. Keep official labels."""
    policy = _admin_vocabulary().get("_admin_parallel_names", {}).get(country)
    if not policy:
        return table
    levels = policy["levels"]
    separator = policy["separator"]
    qualifiers = "|".join(re.escape(q) for q in policy.get("qualifiers", []))
    forms = []
    for level, name in zip(table["admin_level"].to_pylist(), table["name"].to_pylist()):
        variants = []
        if level in levels and name:
            parts = name.split(separator)
            for part in parts:
                short = part.strip()
                if qualifiers:
                    short = re.sub(rf"\s*\((?:{qualifiers})\)(?:\s+\d+[A-Za-z]?)?\s*$", "", short, flags=re.I)
                short = re.sub(r"['\u2019]", "", short)
                if short and short != name:
                    variants.append(short)
        forms.append(variants)
    keys = queries.plain_name_keys(name for variants in forms for name in variants)
    for i in range(max(map(len, forms), default=0)):
        table = table.append_column(f"k_parallel_{i}", pa.array(
            [keys.get(names[i]) if i < len(names) else None for names in forms], type=pa.string()))
    return table


def spine_name_table(country: str) -> tuple[pa.Table, int, frozenset[int]] | None:
    """Keyed Admin 1+ names for one country, cached per selected source.

    Returns the named rows, the deepest level the source serves, and the
    levels that have rows but no names. The table holds only identity text
    and keys (no geometry), the bounded reusable slice that name resolution
    reads on every call.
    """
    country = str(country or "").strip().upper()
    source = _spine_source(country) if country else None
    if source is None:
        return None
    source_identity, load_table, max_level = source
    config = selected_discovery(graph.load_geometry_catalog(), country) if max_level == SPINE_MAX_LEVEL_ADOPTED else {}
    level = config.get("named_admin_level")
    cache_key = (country, source_identity + ":" + config.get("release_manifest_sha256", ""))
    with _SPINE_LOCK:
        cached = _SPINE_CACHE.get(cache_key)
    if cached is not None:
        return cached
    table = load_table()
    if level and level > max_level:
        root = graph.reference_graph_roots()[country]
        rows = queries.partition_index_rows(
            root / graph.PARTITION_INDEXES["identities"], ("family", "kind", "path", "sha256"),
        )
        paths = {graph.published_partition_path(root, r["path"], r["sha256"]) for r in (rows or [])
                 if r["family"] == f"admin_{level}" and r["kind"] == "admin_spine_query_layout"}
        if not paths:
            raise LookupError(f"Missing selected Admin {level} names for {country}")
        deep = queries.projected_spine_names(sorted(paths), level, start=config.get("deep_start"),
                                             exclude_virtual=config.get("exclude_virtual", False))
        table = pa.concat_tables([table, deep.cast(table.schema)])
        max_level = level
    if country in _admin_vocabulary().get("_admin_utf8_as_latin1", {}):
        raw = table["name"].to_pylist()
        forms = [admin_spelling(country, level, name)
                 for level, name in zip(table["admin_level"].to_pylist(), raw)]
        alternate = queries.plain_name_keys(new for old,new in zip(raw,forms) if new and old != new)
        table = table.append_column("k_recovered", pa.array(
            [alternate.get(new) if new != old else None for old,new in zip(raw,forms)], type=pa.string()))
    table = _parallel_keys(table, country)
    named = pc.fill_null(pc.not_equal(table["k_plain"], ""), False)
    levels = set(table["admin_level"].to_pylist())
    named_levels = set(table.filter(named)["admin_level"].to_pylist())
    loaded = (table.filter(named), max_level, frozenset(int(level) for level in levels - named_levels))
    with _SPINE_LOCK:
        _SPINE_CACHE[cache_key] = loaded
    return loaded


def _in_scope(loc_id: Any, parent: str | None, anchor: Any = None) -> bool:
    if not parent:
        return True
    for value in (loc_id, anchor):
        text = str(value or "").upper()
        if text == parent or text.startswith(parent + "-"):
            return True
    return False


def _label_candidate(candidate: dict[str, Any], country: str, table: pa.Table | None) -> dict[str, Any]:
    vocabulary = load_reference_json("admin_levels.json") or {}
    level = candidate.get("admin_level")
    if level is not None:
        present_admin_row(candidate, selected_discovery(graph.load_geometry_catalog(), country))
    labels = (vocabulary.get(country, {}).get(str(level))
              or vocabulary.get("_default", {}).get(str(level)) or [])
    types = (vocabulary.get("_geography_area_types") or {}).get(country) or {}
    family_label = str(candidate.get("family") or "").replace("_", " ")
    area_label = labels[0] if labels else family_label
    peers = vocabulary.get("_admin_peer_suffixes", {}).get(country, {}).get(str(level), {})
    name = str(candidate.get("name") or "").casefold()
    peer_type = next((label for suffix, label in peers.items() if name.endswith(" " + suffix)), None)
    area_type = (types.get(candidate["loc_id"]) or peer_type
                 or (vocabulary.get("_area_type_labels") or {}).get(area_label, area_label))
    if area_type:
        candidate["area_type"] = area_type
    parent_id = candidate.get("anchor_loc_id") if level is None else get_parent_loc_id(candidate["loc_id"])
    if parent_id:
        candidate["parent_loc_id"] = parent_id
        if table is not None:
            parent_rows = table.filter(pc.equal(table["loc_id"], parent_id)).select(["name"]).to_pylist()
            if parent_rows:
                candidate["parent_name"] = parent_rows[0]["name"]
    return candidate


def spine_candidates(
    country: str,
    query: str,
    *,
    levels: list[int] | None = None,
    parent_loc_id: str | None = None,
    include_all_levels: bool = False,
) -> dict[str, Any]:
    """Match a name against one country's shallow spine.

    Exact keys (and Admin 1 codes such as ``OR`` or ``BC``) win over
    suffix-stripped keys, so "Orleans Parish" never ties with Orleans County.
    Within the winning strength callers can request candidates at every level.
    The default restricts the result to the shallowest matching level. Global Baseline
    G-IDs are returned through the shared local-id crosswalk. A miss on a
    level that the source serves without names reports ``names_missing``.
    """
    loaded = spine_name_table(country)
    if loaded is None:
        return {"status": "no_source"}
    table, max_level, unnamed_levels = loaded
    parent = str(parent_loc_id or "").strip().upper() or None
    keys = name_keys(query)
    wanted_levels = [level for level in (levels or range(0, max_level + 1)) if 0 <= level <= max_level]
    if not wanted_levels:
        return {"status": "level_not_served", "max_level": max_level}
    level_mask = pc.is_in(table["admin_level"], value_set=pa.array(wanted_levels, type=table["admin_level"].type))
    attempts = [("exact", ("k_plain", "k_translit", "k_code"), keys["exact"], level_mask)]
    alternate = tuple(col for col in table.column_names if col.startswith("k_parallel_"))
    if alternate:
        attempts.append(("alternate", alternate, keys["exact"], level_mask))
    attempts.append(("stripped", ("k_plain_stripped", "k_translit_stripped"), keys["stripped"], level_mask))
    if "k_recovered" in table.column_names:
        attempts.append(("stripped", ("k_recovered",), keys["exact"], level_mask))
    for level in wanted_levels:
        variants = tuple(v for k in keys["exact"] for v in admin_variants(country, level, k))
        if variants:
            attempts.append(("stripped", ("k_plain", "k_translit"), variants,
                             pc.equal(table["admin_level"], level)))
    for strength, columns, values, selected_levels in attempts:
        if not values:
            continue
        value_set = pa.array(values, type=pa.string())
        mask = None
        for column in columns:
            hit = pc.fill_null(pc.is_in(table[column], value_set=value_set), False)
            mask = hit if mask is None else pc.or_(mask, hit)
        # A bare city name can also denote its parent region. Use only the
        # selected country's declared Admin 1 descriptors and preserve explicit levels.
        suffixes = admin_name_forms().get(country, {}).get("1", ())
        if suffixes and strength == "exact" and include_all_levels and 1 in wanted_levels and pc.any(
                pc.and_(mask, pc.greater(table["admin_level"], 1))).as_py():
            peers = [f"{key} {suffix}" for key in keys["exact"] for suffix in suffixes
                     if not any(key.endswith(" " + item) for item in suffixes)]
            if peers:
                peer_keys = pa.array(peers, type=pa.string())
                peer_mask = pc.or_(pc.is_in(table["k_plain"], value_set=peer_keys),
                                   pc.is_in(table["k_translit"], value_set=peer_keys))
                mask = pc.or_(mask, pc.and_(pc.equal(table["admin_level"], 1), peer_mask))
        # At a requested level, peer types are equally valid interpretations
        # of a bare name. Explicit qualifiers and unrestricted place lookup retain priority.
        if strength == "stripped" and levels and len(levels) == 1 and not include_all_levels:
            suffixes = _admin_vocabulary().get("_admin_peer_suffixes", {}).get(country, {}).get(str(levels[0]), ())
            peers = [f"{key} {suffix}" for key in keys["exact"] for suffix in suffixes
                     if not any(key.endswith(" " + item) for item in suffixes)]
            if peers:
                mask = pc.or_(mask, pc.fill_null(pc.is_in(table["k_plain"], value_set=pa.array(peers)), False))
        rows = []
        for row in table.filter(pc.and_(mask, selected_levels)).select(["loc_id", "admin_level", "name"]).to_pylist():
            row["loc_id"] = translate_geometry_id_to_local_id(str(row["loc_id"]))
            if _in_scope(row["loc_id"], parent) and str(row["loc_id"]).upper() != parent:
                rows.append(row)
        if not rows:
            continue
        unique = list({row["loc_id"]: row for row in rows}.values())
        shallowest = min(int(row["admin_level"]) for row in unique)
        best = sorted((row for row in unique if include_all_levels or int(row["admin_level"]) == shallowest),
                      key=lambda row: (row["admin_level"], row["loc_id"]))
        for row in best:
            _label_candidate(row, country, table)
        if len(best) == 1:
            return {"status": "matched", "match": best[0], "strength": strength}
        return {"status": "ambiguous", "candidates": best, "strength": strength}
    if unnamed_levels.intersection(wanted_levels):
        return {"status": "names_missing", "levels": sorted(unnamed_levels.intersection(wanted_levels))}
    return {"status": "not_found"}


def coextensive_admin_name_pair(country: str, candidates: list[dict[str, Any]]) -> tuple[dict, dict] | None:
    """Group adjacent Admin levels only when their selected polygons are identical."""
    admin = sorted((row for row in candidates if isinstance(row.get("admin_level"), int)),
                   key=lambda row: row["admin_level"])
    if len(admin) != 2:
        return None
    parent, child = admin
    if child["admin_level"] > SPINE_MAX_LEVEL_ADOPTED or child.get("parent_loc_id") != parent.get("loc_id"):
        return None
    if not layout_available(country):
        return None

    from ..queries.points import read_rows_by_ids

    ids = [parent["loc_id"], child["loc_id"]]
    rows = read_rows_by_ids(layout_root(country) / "admin_0_3.parquet", ids, id_column="loc_id",
                            columns=["geometry"], raw_geoparquet=True)
    if rows is None or len(rows) != 2:
        return None
    left, right = rows["geometry"].tolist()
    if not all(isinstance(value, (bytes, bytearray, memoryview)) and 0 < len(value) <= 2 * 1024 * 1024
               for value in (left, right)):
        return None
    from shapely import from_wkb

    left_shape, right_shape = from_wkb(bytes(left)), from_wkb(bytes(right))
    if (left_shape.is_empty or right_shape.is_empty or left_shape.area <= 0 or right_shape.area <= 0
            or not left_shape.is_valid or not right_shape.is_valid):
        return None
    return (parent, child) if left_shape.equals(right_shape) else None


@lru_cache(maxsize=32)
def _place_alias_partitions(root_text: str) -> tuple[tuple[Path, str], ...]:
    """Published alias partitions holding city and urban-area names for one graph.

    Only partition identities are cached. Read locations are resolved per call
    (hosted hydrates small files into an evictable local cache), and a failed
    index read raises instead of caching an empty result.
    """
    root = Path(root_text)
    try:
        rows = queries.partition_index_rows(
            root / graph.PARTITION_INDEXES["aliases"], ("family", "path", "sha256"),
        )
    except Exception as exc:
        raise LookupError(f"alias partition index could not be read for {root_text}") from exc
    if not rows:
        raise LookupError(f"alias partition index could not be read for {root_text}")
    selected = [row for row in rows if row.get("family") in PLACE_FAMILIES]
    if any(not isinstance(row.get("path"), str) or not isinstance(row.get("sha256"), str)
           for row in selected):
        raise LookupError(f"place alias partition lacks a published hash or path for {root_text}")
    return tuple(dict.fromkeys(
        (graph.published_partition_path(root, row["path"], row["sha256"]), row["family"])
        for row in selected
    ))


def _place_anchor(loc_id: str) -> str | None:
    """Return the admin prefix encoded in an anchored place loc_id."""
    for marker in ("-PLACE-", "-URBAN-"):
        if marker in loc_id:
            prefix = loc_id.split(marker, 1)[0]
            if len(prefix.split("-")) >= 3:
                return prefix
    return None


def polygon_candidates(country: str, query: str, parent: str | None, *, alternative: bool = False, council: bool = False):
    """Match qualified family names only within an admitted current polygon edition."""
    from .selected_family_query import selected_family_point_route

    config = selected_discovery(graph.load_geometry_catalog(), country)
    if not config.get("polygon_routes"):
        return None
    family = config.get("alternative_family") if alternative else None
    if council:
        family = config.get("council_family")
    if (alternative or council) and not family:
        return None
    keys = name_keys(query)["exact"]
    if not keys:
        return None
    if not alternative and not council:
        for target, pattern, replacement in config.get("name_forms", []):
            match = re.fullmatch(pattern, keys[0])
            if match:
                family, keys = target, [match.expand(replacement)]
                break
    if not family:
        return None
    route = selected_family_point_route(country, family)
    if not route or not route.embedded_current_source:
        return None
    source = route.embedded_current_source
    rows = queries.polygon_names(route.index, route.name_column, route.stored_release or source, list(keys))
    labels = config.get("place_labels", {})
    return [{"loc_id": loc_id, "name": name, "family": family, "name_match_strength": "exact",
             "source_vintage": source,
             "area_type": next((v for k, v in labels.items() if loc_id.startswith(k)), family.replace("_", " "))}
            for loc_id, name in rows if _in_scope(loc_id, parent)]


_NAME_BATCH = ContextVar("place_lookup_batch", default=None)


@contextmanager
def name_batch(requests):
    """Keep shared reads within this request and this catalog selection."""
    names = {}
    for country, query in requests:
        if country and query:
            names.setdefault(country, set()).add(query)
    token = _NAME_BATCH.set((names, {}))
    try:
        yield
    finally:
        _NAME_BATCH.reset(token)


def _place_rows(country, query, paths, keys, parent, forms):
    batch = _NAME_BATCH.get()
    allow_short = not re.fullmatch(r"[A-Z]{3}", query.strip())
    if batch and not parent:
        names, memo = batch
        group = names.get(country, ())
        if query in group and 2 <= len(group) <= 50:
            cache_key = (country, tuple(paths))
            if cache_key not in memo:
                memo[cache_key] = queries.place_alias_batch(paths, {name_keys(n)["exact"] for n in group}, forms)
            rows = memo[cache_key][keys]
            return rows if allow_short else [row for row in rows if row[2] == 0]
    return queries.place_name_alias_rows(paths, list(keys), parent_loc_id=parent, name_forms=forms,
                                         allow_short_forms=allow_short)


def place_candidates(country: str, query: str, *, parent_loc_id: str | None = None) -> dict[str, Any]:
    """Match a name against one country graph's city and urban-area names.

    Use the published aliases and the name conventions in the shared reference
    data. Exact names rank before short forms and qualified alternatives.
    """
    country = str(country or "").strip().upper()
    root = graph.reference_graph_roots().get(country)
    partitions = _place_alias_partitions(str(root)) if root else ()
    if not partitions:
        return {"status": "no_source"}
    keys = name_keys(query)["exact"]
    if not keys:
        return {"status": "not_found"}
    parent = str(parent_loc_id or "").strip().upper() or None
    rules = (load_reference_json("admin_levels.json") or {}).get("_place_name_forms") or {}
    name_forms = {"qualifier": "^$", "compound": "^()$", "suffix": "^$", "prefix": "^()$",
                  **rules.get("_default", {}), **rules.get(country, {})}
    alias_rows = []
    for family in PLACE_FAMILIES:
        paths = [path for path, partition_family in partitions if partition_family == family]
        if not paths:
            continue
        alias_rows.extend(
            (int(rank), str(loc_id), str(name), family, vintage, anchor)
            for loc_id, name, rank, vintage, anchor in _place_rows(country, query, paths, keys, parent, name_forms)
        )
    if not alias_rows:
        return {"status": "not_found"}
    candidates_by_id: dict[str, dict[str, Any]] = {}
    for rank, loc_id, name, family, vintage, published_anchor in sorted(alias_rows, key=lambda row: (
        row[0], PLACE_FAMILY_RANK[row[3]], row[1], row[2], row[4] or "",
    )):
        # City and Village can be part of the actual name (Mass City,
        # Highlands Village). A shortened key alone cannot establish identity.
        if rank == 1 and re.search(r"\s+(city|village)$", name, re.IGNORECASE):
            continue
        anchor = published_anchor or _place_anchor(loc_id)
        if not _in_scope(loc_id, parent, anchor):
            continue
        candidate = {
            "loc_id": loc_id,
            "name": name,
            "family": family,
            "anchor_loc_id": anchor,
            **({"source_vintage": vintage} if vintage else {}),
            "name_match_strength": ("exact", "short_form", "qualified")[rank],
        }
        candidates_by_id.setdefault(loc_id, candidate)
    candidates = list(candidates_by_id.values())
    if not candidates:
        return {"status": "not_found"}
    first = candidates[0]
    best = [c for c in candidates if (c["name_match_strength"], c["family"]) ==
            (first["name_match_strength"], first["family"])]
    spine = spine_name_table(country)
    catalog = graph.load_geometry_catalog()
    config = selected_discovery(catalog, country)
    labels = config.get("place_labels", {})
    for candidate in best:
        _label_candidate(candidate, country, spine[0] if spine else None)
        for prefix, label in labels.items():
            if candidate["loc_id"].startswith(prefix):
                candidate["area_type"] = label
                break
    if config.get("state_code_pattern") and spine:
        states = {r["loc_id"]: r["name"] for r in spine[0].filter(pc.equal(spine[0]["admin_level"], 1))
                  .select(["loc_id", "name"]).to_pylist()}
        for candidate in best:
            code = re.fullmatch(config["state_code_pattern"], candidate["loc_id"])
            state = f"{country}-{code[1]}" if code else None
            if state in states:
                candidate.update(state_loc_id=state, state_name=states[state])
    if config.get("related_place_sources"):
        from .related_place_records import group_place_records

        best = group_place_records(catalog, country, best, config["related_place_sources"])
    if config.get("council_family") and first["name_match_strength"] == "exact":
        best.extend(polygon_candidates(country, query, parent, council=True) or [])
    if len(best) == 1:
        return {"status": "matched", "match": best[0]}
    return {"status": "ambiguous", "candidates": best}
