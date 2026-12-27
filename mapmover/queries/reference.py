"""Named reads of the integrated geographic reference graph.

Every read of a reference graph table (identities, aliases, relationships,
partition and routing indexes, discovery indexes, crosswalks, identity bridge
partitions, spine and place names) is one function here, run on connections
from ``duckdb_helpers``. The runtime modules decide which files to read
(routing, country authority, cloud release layout) and what the rows mean;
they hand file lists to these functions and never write SQL.
"""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any, Iterable

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from ..duckdb_helpers import (
    is_cloud_mode,
    lease_query_connection,
    parquet_columns,
    path_to_uri,
    quote_ident,
    run_df,
)
from .tables import select_rows

PUBLIC_ALIAS_TYPE = "preferred_public_loc_id"
PUBLIC_REFERENCE_PREFIX = "public."
LEGACY_PUBLIC_REFERENCE_PREFIX = "daedalmap.public."

#: Identity columns read from partitions. Partitions span countries and
#: families with differing schemas, and some carry a GEOMETRY column DuckDB
#: cannot return through ``SELECT *``. Naming the columns keeps the result
#: stable; ``union_by_name`` fills a missing one with NULL.
IDENTITY_COLUMNS = (
    "loc_id", "family", "geography_family", "native_id", "name", "parent_loc_id", "admin_level",
    "namespace_release", "valid_from", "valid_to", "frame_id", "has_shape", "geometry_bank",
    "geometry_status", "source_system", "source_vintage", "geometry_loc_id",
    "source_loc_id", "sibling_level", "sibling_anchor_loc_id",
    "smallest_full_container_loc_id", "crosses_sibling_boundaries_at_or_above_anchor",
    "source_area_sq_km", "assignment_method", "subtype", "source_native_subtype",
)

#: Alias columns returned to callers. resolve_alias hands whole rows to the
#: reference API, so this is the full published alias schema; only columns
#: present in the selected partitions are read.
ALIAS_COLUMNS = (
    "loc_id", "reference_system", "external_id", "alias_type", "source_system",
    "source_vintage", "country_scope", "namespace_release", "valid_from", "valid_to",
    "family", "geography_family", "language",
)
LOC_ID_ALIAS_COLUMNS = (
    "loc_id", "reference_system", "external_id", "alias_type", "source_system", "source_vintage",
)
PUBLIC_ALIAS_COLUMNS = ("loc_id", "reference_system", "external_id")
DISCOVERY_ALIAS_COLUMNS = ("external_id", "reference_system", "loc_id", "country_scope")

#: Relationship edge columns returned to callers (full edge schema).
RELATIONSHIP_COLUMNS = (
    "relationship_id", "source_loc_id", "target_loc_id", "source_family", "target_family",
    "relationship_type", "relationship_subtype", "relationship_vintage", "valid_from",
    "valid_to", "authority", "source_name", "target_name", "source_area_share",
    "target_area_share", "is_primary", "method",
)
RELATIONSHIP_PAIR_COLUMNS = (
    "source_loc_id", "target_loc_id", "source_family", "target_family",
    "relationship_id", "relationship_type", "relationship_subtype",
    "relationship_vintage", "valid_from", "valid_to", "authority",
    "source_area_share", "target_area_share", "match_share", "method",
)
#: Strict Admin parent partitions reference the spine bank itself; the edge is
#: loc_id -> parent_id.
SPINE_PARENT_COLUMNS = (
    "loc_id", "parent_id", "admin_level", "parent_admin_level",
    "source_vintage", "valid_from", "valid_to", "source_system",
)
SPINE_PARENT_PAIR_COLUMNS = (
    "loc_id", "parent_id", "source_vintage", "valid_from", "valid_to", "source_system",
)

#: Crosswalk columns that reach callers or drive filtering and ranking.
CROSSWALK_COLUMNS = (
    "source_family", "source_id", "source_loc_id", "source_name",
    "target_family", "target_admin_level", "target_id", "target_loc_id", "target_name",
    "intersection_area", "source_area_share", "target_area_share",
    "rank_by_source_area", "rank_by_target_area", "is_primary", "primary_policy",
    "relationship_vintage",
)

IDENTITY_RECENCY_ORDER = (
    "CASE WHEN valid_to IS NULL OR CAST(valid_to AS VARCHAR) = '' THEN 0 ELSE 1 END ASC, "
    "NULLIF(CAST(valid_from AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(namespace_release AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(source_vintage AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(geography_family AS VARCHAR), '') DESC NULLS LAST, "
    "NULLIF(CAST(family AS VARCHAR), '') DESC NULLS LAST"
)

_IDENTITY_OUTER_COLUMNS = ", ".join(f'"{column}"' for column in IDENTITY_COLUMNS)
_PUBLIC_ALIAS_PREDICATE = (
    "lower(alias_type) = ? "
    "AND (lower(reference_system) LIKE ? OR lower(reference_system) LIKE ?)"
)
_PUBLIC_ALIAS_PARAMS = (
    PUBLIC_ALIAS_TYPE,
    f"{PUBLIC_REFERENCE_PREFIX}%",
    f"{LEGACY_PUBLIC_REFERENCE_PREFIX}%",
)

# Letters NFKD accent stripping cannot reduce to ASCII.
_FOLDS = (
    ("ß", "ss"), ("ø", "o"), ("æ", "ae"), ("œ", "oe"),
    ("ł", "l"), ("đ", "d"), ("þ", "th"), ("ı", "i"),
)
_TRANSLITERATIONS = (("ä", "ae"), ("ö", "oe"), ("ü", "ue"))
_ADMIN_SUFFIX_PATTERN = (
    r"\b(county of|county|parish|borough|municipality|municipio|district|region|"
    r"province|state|prefecture|department|departement|oblast)\b"
)


# ---------------------------------------------------------------------------
# Shared plumbing
# ---------------------------------------------------------------------------

def _sql_path(path: Path) -> str:
    return path_to_uri(path).replace("'", "''")


def _path_list(paths: Iterable[Path]) -> str:
    return "[" + ", ".join(f"'{_sql_path(path)}'" for path in paths) + "]"


def _fetch_dicts(connection, sql: str, params: list) -> list[dict[str, Any]]:
    cursor = connection.execute(sql, params)
    columns = [item[0] for item in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def _present_columns(paths: list[Path], wanted: Iterable[str]) -> str:
    """Quoted, comma-joined subset of ``wanted`` present in any of ``paths``.

    ``union_by_name`` exposes a column when any file carries it, so the
    intersection matches what a wildcard read would have returned.
    """
    available: set[str] = set()
    for path in paths:
        try:
            available.update(parquet_columns(path))
        except Exception:
            continue
    return ", ".join(f'"{column}"' for column in wanted if column in available)


# ---------------------------------------------------------------------------
# Partition and routing indexes
# ---------------------------------------------------------------------------

def partition_index_rows(
    index_path: Path, columns: Iterable[str], *, equals: dict[str, Any] | None = None,
) -> list[dict[str, Any]] | None:
    """Rows of one partition index (path, sha256, kind, selector, family, ...).

    ``equals`` keeps rows whose columns equal the given values. ``None`` means
    the index is neither a local file nor readable through the cloud lane;
    read failures raise.
    """
    columns = list(columns)
    if index_path.is_file():
        filters = [(column, "=", value) for column, value in (equals or {}).items()] or None
        return pq.read_table(index_path, columns=columns, filters=filters).to_pylist()
    if is_cloud_mode():
        frame = select_rows(index_path, columns=columns, exact_filters=equals)
        return frame.to_dict(orient="records")
    return None


def route_index_paths(index_path: Path, key: str, values: list[str]) -> list[str]:
    """Partition paths a routing index names for ``key IN values``.

    Raises when the index is absent or lacks the key or path columns.
    """
    if index_path.is_file():
        if not {key, "path"}.issubset(pq.ParquetFile(index_path).schema_arrow.names):
            raise ValueError("routing index lacks required columns")
        return pq.read_table(
            index_path, columns=["path"], filters=[(key, "in", values)],
        ).to_pydict().get("path", [])
    if is_cloud_mode():
        if not {key, "path"}.issubset(parquet_columns(index_path)):
            raise ValueError("routing index lacks required columns")
        frame = select_rows(index_path, columns=["path"], in_filters={key: values})
        return frame["path"].tolist() if "path" in frame.columns else []
    raise FileNotFoundError(index_path)


# ---------------------------------------------------------------------------
# Identities
# ---------------------------------------------------------------------------

def _identity_expressions(paths: list[Path]) -> str:
    """Select list naming every IDENTITY_COLUMNS entry, NULL where absent."""
    available: set[str] = set()
    for path in paths:
        try:
            available.update(parquet_columns(path))
        except Exception:
            continue
    expressions: list[str] = []
    for column in IDENTITY_COLUMNS:
        if column == "family" and "admin_level" in available:
            expressions.append(
                "COALESCE(family, 'admin_' || CAST(CAST(admin_level AS BIGINT) AS VARCHAR)) AS family"
                if "family" in available else
                "'admin_' || CAST(CAST(admin_level AS BIGINT) AS VARCHAR) AS family"
            )
        elif column == "parent_loc_id" and "parent_id" in available:
            expressions.append(
                "COALESCE(parent_loc_id, parent_id) AS parent_loc_id"
                if "parent_loc_id" in available else
                "parent_id AS parent_loc_id"
            )
        else:
            expressions.append(column if column in available else f"NULL AS {column}")
    return ", ".join(expressions)


def identities_by_ids(paths: list[Path], loc_ids: list[str]) -> list[dict[str, Any]]:
    """The most recent identity row per requested loc_id from ``paths``."""
    placeholders = ", ".join("?" for _ in loc_ids)
    with lease_query_connection() as connection:
        return _fetch_dicts(
            connection,
            f"""WITH candidates AS (
                    SELECT {_identity_expressions(paths)}
                    FROM read_parquet({_path_list(paths)}, union_by_name=True)
                    WHERE loc_id IN ({placeholders})
                ), ranked AS (
                    SELECT {_IDENTITY_OUTER_COLUMNS}, row_number() OVER (
                        PARTITION BY loc_id ORDER BY {IDENTITY_RECENCY_ORDER}
                    ) AS __identity_rank
                    FROM candidates
                )
                SELECT {_IDENTITY_OUTER_COLUMNS} FROM ranked WHERE __identity_rank = 1""",
            list(loc_ids),
        )


def identity_versions_by_id(paths: list[Path], loc_id: str) -> list[dict[str, Any]]:
    """Every identity version of one loc_id, explicit validity windows first."""
    with lease_query_connection() as connection:
        return _fetch_dicts(
            connection,
            f"""SELECT {_IDENTITY_OUTER_COLUMNS} FROM (
                    SELECT {_identity_expressions(paths)}
                    FROM read_parquet({_path_list(paths)}, union_by_name=True)
                ) AS candidates
                WHERE loc_id = ?
                ORDER BY
                  CASE WHEN NULLIF(CAST(valid_from AS VARCHAR), '') IS NOT NULL
                              OR NULLIF(CAST(valid_to AS VARCHAR), '') IS NOT NULL
                       THEN 0 ELSE 1 END,
                  {IDENTITY_RECENCY_ORDER}""",
            [str(loc_id)],
        )


# ---------------------------------------------------------------------------
# Aliases
# ---------------------------------------------------------------------------

def aliases_by_loc_id(paths: list[Path], loc_id: str, limit: int) -> list[dict[str, Any]]:
    """Alias rows owned by one loc_id."""
    selected = _present_columns(paths, LOC_ID_ALIAS_COLUMNS)
    if not paths or not selected:
        return []
    with lease_query_connection() as connection:
        return _fetch_dicts(
            connection,
            f"""SELECT {selected} FROM read_parquet({_path_list(paths)}, union_by_name=True)
                WHERE loc_id = ? ORDER BY reference_system, external_id LIMIT ?""",
            [str(loc_id), max(1, int(limit))],
        )


def aliases_by_external_id(
    paths: list[Path], reference_system: str, external_id: str, limit: int,
) -> list[dict[str, Any]]:
    """Full alias rows for one external id in one reference system."""
    selected = _present_columns(paths, ALIAS_COLUMNS)
    if not paths or not selected:
        return []
    with lease_query_connection() as connection:
        return _fetch_dicts(
            connection,
            f"""SELECT {selected} FROM read_parquet({_path_list(paths)}, union_by_name=True)
                WHERE lower(reference_system) = lower(?) AND external_id = ?
                ORDER BY loc_id LIMIT ?""",
            [str(reference_system), str(external_id), max(1, int(limit))],
        )


def public_aliases_by_external_ids(
    paths: list[Path],
    external_ids: list[str],
    *,
    columns: tuple[str, ...] = PUBLIC_ALIAS_COLUMNS,
    exact_ids: bool = False,
    present_only: bool = True,
) -> list[dict[str, Any]]:
    """Preferred-public alias rows (public.* and legacy public systems).

    Ids compare case-insensitively against upper-cased ``external_ids`` unless
    ``exact_ids``; rows come back ordered by id, system, loc_id unless the
    caller reads a discovery index (``exact_ids``), which is left unordered.
    ``present_only`` drops columns the files lack instead of failing the query.
    """
    selected = _present_columns(paths, columns) if present_only else ", ".join(columns)
    if not paths or not selected or not external_ids:
        return []
    placeholders = ", ".join("?" for _ in external_ids)
    id_expression = "external_id" if exact_ids else "upper(external_id)"
    order = "" if exact_ids else " ORDER BY external_id, reference_system, loc_id"
    with lease_query_connection() as connection:
        return _fetch_dicts(
            connection,
            f"""SELECT {selected} FROM read_parquet({_path_list(paths)}, union_by_name=True)
                WHERE {id_expression} IN ({placeholders}) AND {_PUBLIC_ALIAS_PREDICATE}{order}""",
            [*external_ids, *_PUBLIC_ALIAS_PARAMS],
        )


def discovery_aliases(
    index_path: Path,
    external_ids: list[str],
    country: str,
    *,
    reference_system: str | None = None,
    limit: int,
) -> list[dict[str, Any]]:
    """Exact aliases for external ids in one country's discovery index."""
    placeholders = ", ".join("?" for _ in external_ids)
    system_filter = " AND lower(reference_system) = lower(?)" if reference_system else ""
    parameters: list[Any] = [path_to_uri(index_path), *external_ids, country]
    if reference_system:
        parameters.append(str(reference_system))
    parameters.append(limit)
    with lease_query_connection() as connection:
        return _fetch_dicts(
            connection,
            f"""SELECT {', '.join(DISCOVERY_ALIAS_COLUMNS)}
                FROM read_parquet(?)
                WHERE external_id IN ({placeholders}) AND country_scope = ?{system_filter}
                ORDER BY reference_system, external_id, loc_id LIMIT ?""",
            parameters,
        )


def public_alias_systems(paths: list[Path]) -> list[dict[str, Any]]:
    """Per-system counts of preferred-public aliases in the alias partitions."""
    if not paths:
        return []
    with lease_query_connection() as connection:
        cursor = connection.execute(
            f"""SELECT reference_system,
                       count(*) AS alias_count,
                       count(DISTINCT external_id) AS public_id_count,
                       count(DISTINCT loc_id) AS identity_count
                FROM read_parquet({_path_list(paths)}, union_by_name=True)
                WHERE {_PUBLIC_ALIAS_PREDICATE}
                GROUP BY reference_system
                ORDER BY reference_system""",
            list(_PUBLIC_ALIAS_PARAMS),
        )
        return [
            {
                "system": row[0],
                "alias_count": int(row[1]),
                "public_id_count": int(row[2]),
                "identity_count": int(row[3]),
            }
            for row in cursor.fetchall()
        ]


# ---------------------------------------------------------------------------
# Relationship partitions
# ---------------------------------------------------------------------------

#: Edge order before LIMIT, so a page is the same rows on every call.
EDGE_ORDER_COLUMNS = (
    "relationship_type", "relationship_vintage", "relationship_id",
    "source_loc_id", "target_loc_id", "loc_id", "parent_id",
)


def _partition_edges(
    path: Path,
    wanted: tuple[str, ...],
    available: set[str],
    equals: dict[str, str],
    exclude: tuple[str, str] | None,
    limit: int,
) -> list[dict[str, Any]]:
    selected = ", ".join(f'"{name}"' for name in wanted if name in available)
    order = ", ".join(f'"{name}"' for name in EDGE_ORDER_COLUMNS if name in available and name in wanted)
    predicate = " AND ".join(f"{column} = ?" for column in equals)
    parameters: list[Any] = list(equals.values())
    if exclude is not None:
        predicate += f" AND {exclude[0]} IS DISTINCT FROM ?"
        parameters.append(exclude[1])
    parameters.append(limit)
    with lease_query_connection() as connection:
        return _fetch_dicts(
            connection,
            f"SELECT {selected} FROM read_parquet({_path_list([path])}) WHERE {predicate} "
            f"ORDER BY {order} LIMIT ?",
            parameters,
        )


def relationship_edges(
    path: Path, available: set[str], equals: dict[str, str],
    exclude: tuple[str, str] | None, limit: int,
) -> list[dict[str, Any]]:
    """Edge rows (RELATIONSHIP_COLUMNS) of one relationship partition."""
    return _partition_edges(path, RELATIONSHIP_COLUMNS, available, equals, exclude, limit)


def relationship_pair_edges(
    path: Path, available: set[str], source_loc_id: str, target_loc_id: str, limit: int,
) -> list[dict[str, Any]]:
    """Edge rows from one source to one target in a relationship partition."""
    return _partition_edges(
        path, RELATIONSHIP_PAIR_COLUMNS, available,
        {"source_loc_id": source_loc_id, "target_loc_id": target_loc_id}, None, limit,
    )


def spine_parent_edges(
    path: Path, available: set[str], equals: dict[str, str],
    exclude: tuple[str, str] | None, limit: int,
) -> list[dict[str, Any]]:
    """Parent rows of a strict Admin parent partition (loc_id -> parent_id)."""
    return _partition_edges(path, SPINE_PARENT_COLUMNS, available, equals, exclude, limit)


def spine_parent_pair_edges(
    path: Path, available: set[str], loc_id: str, parent_id: str, limit: int,
) -> list[dict[str, Any]]:
    """Parent rows linking one child to one parent in a strict Admin parent partition."""
    return _partition_edges(
        path, SPINE_PARENT_PAIR_COLUMNS, available,
        {"loc_id": loc_id, "parent_id": parent_id}, None, limit,
    )


# ---------------------------------------------------------------------------
# Crosswalks
# ---------------------------------------------------------------------------

def crosswalk_columns(crosswalk_path: Path) -> list[str]:
    """CROSSWALK_COLUMNS present in one crosswalk artifact, in schema order."""
    available = parquet_columns(crosswalk_path)
    return [column for column in CROSSWALK_COLUMNS if column in available]


def crosswalk_rows(
    crosswalk_path: Path,
    *,
    exact: dict[str, Any] | None = None,
    in_values: dict[str, list[Any]] | None = None,
    order_by: str | None = None,
    limit: int | None = None,
) -> pd.DataFrame:
    """Crosswalk rows matching exact values or id lists (empty when no artifact)."""
    if not is_cloud_mode() and not crosswalk_path.exists():
        return pd.DataFrame()
    columns = crosswalk_columns(crosswalk_path)
    return select_rows(
        crosswalk_path, columns=columns, exact_filters=exact, in_filters=in_values,
        order_by=order_by, limit=limit,
    )


def crosswalk_rows_ranked(
    crosswalk_path: Path,
    input_column: str,
    canonical_values: list[str],
    native_values: list[str],
    rank_column: str,
    limit: int,
) -> pd.DataFrame | None:
    """Rows for canonical loc_ids or native ids, best ``limit`` ranks per input loc_id."""
    canonical = list(dict.fromkeys(value for value in canonical_values if value))
    native = list(dict.fromkeys(value for value in native_values if value))
    if not canonical and not native:
        return None
    id_column = input_column.removesuffix("_loc_id") + "_id"
    columns = crosswalk_columns(crosswalk_path)
    if not columns:
        raise ValueError(f"{crosswalk_path} has none of the crosswalk columns")
    selected = ", ".join(quote_ident(column) for column in columns)
    canonical_placeholders = ", ".join("?" for _ in canonical)
    native_placeholders = ", ".join("?" for _ in native)
    sql = (
        f"SELECT {selected} FROM read_parquet(?) WHERE "
        f"{quote_ident(input_column)} IN ({canonical_placeholders}) "
        f"OR {quote_ident(id_column)} IN ({native_placeholders}) "
        f"QUALIFY ROW_NUMBER() OVER (PARTITION BY {quote_ident(input_column)} "
        f"ORDER BY {quote_ident(rank_column)} ASC NULLS LAST) <= ?"
    )
    return run_df(sql, [path_to_uri(crosswalk_path), *canonical, *native, limit])


# ---------------------------------------------------------------------------
# External identifier bridges
# ---------------------------------------------------------------------------

def bridge_edge_rows(
    paths: list[Path],
    *,
    id_column: str,
    values: list[str],
    equals: list[tuple[str, str]],
    wanted: Iterable[str],
) -> list[dict[str, Any]]:
    """Whole bridge edges for ids in ``id_column``, plus the source ``filename``.

    Only ``wanted`` columns some partition carries are read, as a wildcard
    read would have returned them.
    """
    clauses = [f"{quote_ident(id_column)} IN ({', '.join('?' for _ in values)})"]
    parameters: list[Any] = [[path_to_uri(path) for path in paths], *values]
    for column, value in equals:
        clauses.append(f"{quote_ident(column)} = ?")
        parameters.append(value)
    available: set[str] = set()
    for path in paths:
        try:
            available.update(parquet_columns(path))
        except Exception:
            continue
    selected = [quote_ident(name) for name in wanted if name in available] + ["filename"]
    frame = run_df(
        f"SELECT {', '.join(selected)} FROM read_parquet(?, union_by_name=true, filename=true) "
        "WHERE " + " AND ".join(clauses),
        parameters,
    )
    return [] if frame is None else frame.to_dict("records")


# ---------------------------------------------------------------------------
# Name matching (spine and place names)
# ---------------------------------------------------------------------------

def name_key_sql(column: str, *, transliterate: bool = False, strip_suffixes: bool = False) -> str:
    """SQL expression that normalizes ``column`` to one match key."""
    expression = f"replace(lower(CAST({column} AS VARCHAR)), '&', ' and ')"
    for source, target in (_TRANSLITERATIONS if transliterate else ()) + _FOLDS:
        expression = f"replace({expression}, '{source}', '{target}')"
    expression = f"strip_accents({expression})"
    if strip_suffixes:
        expression = f"regexp_replace({expression}, '{_ADMIN_SUFFIX_PATTERN}', ' ', 'g')"
    return rf"trim(regexp_replace({expression}, '[^\p{{L}}\p{{M}}\p{{N}}]+', ' ', 'g'))"


def _key_select(column: str) -> str:
    return ", ".join((
        f"{name_key_sql(column)} AS k_plain",
        f"{name_key_sql(column, transliterate=True)} AS k_translit",
        f"{name_key_sql(column, strip_suffixes=True)} AS k_plain_stripped",
        f"{name_key_sql(column, transliterate=True, strip_suffixes=True)} AS k_translit_stripped",
    ))


def plain_name_keys(values: Iterable[str]) -> dict[str, str]:
    """Use the same query normalization for a batch of raw reference names."""
    unique = sorted(set(values))
    if not unique:
        return {}
    with lease_query_connection() as connection:
        return dict(connection.execute(
            f"SELECT v, {name_key_sql('v')} FROM unnest(?::VARCHAR[]) AS t(v)", [unique]
        ).fetchall())


def name_match_keys(text: str) -> tuple[str, str, str, str] | None:
    """Plain, transliterated, and suffix-stripped keys for one query text."""
    with lease_query_connection() as connection:
        return connection.execute(
            f"SELECT {_key_select('v')} FROM (SELECT CAST(? AS VARCHAR) AS v)", [str(text or "")]
        ).fetchone()


def _spine_name_table(inner_sql: str, params: list[Any]) -> pa.Table:
    with lease_query_connection() as connection, warnings.catch_warnings():
        # The leased connection is a DB-API result; the copy warning is expected.
        warnings.simplefilter("ignore", UserWarning)
        return connection.execute(
            f"""SELECT loc_id, admin_level, name, {_key_select('name')},
                       CASE WHEN admin_level = 1 THEN lower(split_part(loc_id, '-', 2)) END AS k_code
                FROM ({inner_sql})""",
            params,
        ).to_arrow_table()


def projected_spine_names(paths: list[Path], level: int, *, start=None, exclude_virtual=False) -> pa.Table:
    """Project only identity columns from the selected deep partitions."""
    if is_cloud_mode():
        from ..paths import DATA_ROOT
        from ..runtime.published_artifacts import resolve_data_artifact_uri

        uris = [resolve_data_artifact_uri(p, data_root=DATA_ROOT, max_bytes=0) for p in paths]
    else:
        uris = [path_to_uri(p) for p in paths]
    return _spine_name_table(
        "SELECT loc_id, admin_level, name FROM read_parquet(?) WHERE admin_level BETWEEN ? AND ?"
        + (" AND source_system <> 'spine_virtual'" if exclude_virtual else ""),
        [uris, start or level, level],
    )


def polygon_names(path: Path, column: str, release: str, keys: list[str]) -> list[tuple]:
    """Match the current polygon labels without reading geometry."""
    if column not in {"name", "source_name"}:
        raise ValueError("Unknown polygon name column")
    with lease_query_connection() as connection:
        return connection.execute(
            f"""SELECT DISTINCT loc_id, {column} FROM read_parquet(?)
                WHERE source_release = ? AND list_contains(?, {name_key_sql(column)})
                ORDER BY loc_id""", [path_to_uri(path), release, keys],
        ).fetchall()


def adopted_spine_names(bank_path: Path, max_level: int) -> pa.Table:
    """Keyed Admin 0..max_level names from a country's admitted Admin 0-3 bank."""
    return _spine_name_table(
        "SELECT loc_id, admin_level, name FROM read_parquet(?) WHERE admin_level BETWEEN 0 AND ?",
        [path_to_uri(bank_path), max_level],
    )


def admin_name_lookup_names(
    lookup_path: Path, max_level: int, *, bank_path: Path | None = None,
) -> pa.Table:
    """Key admitted aliases and retain the selected bank's full name roster."""
    if bank_path is not None:
        with lease_query_connection() as connection:
            return connection.execute(
                f"""WITH spine AS (
                       SELECT loc_id, CAST(admin_level AS INTEGER) AS admin_level, name
                       FROM read_parquet(?) WHERE admin_level BETWEEN 0 AND ?
                   ), names AS (
                       SELECT loc_id, admin_level, name, name AS match_name FROM spine
                       UNION
                       SELECT spine.loc_id, spine.admin_level, spine.name, alias.name
                       FROM spine JOIN read_parquet(?) AS alias USING (loc_id, admin_level)
                   )
                   SELECT loc_id, admin_level, name, {_key_select('match_name')},
                          CASE WHEN admin_level = 1 THEN lower(split_part(loc_id, '-', 2)) END AS k_code
                   FROM names""",
                [path_to_uri(bank_path), max_level, path_to_uri(lookup_path)],
            ).to_arrow_table()
    return _spine_name_table(
        "SELECT loc_id, CAST(admin_level AS INTEGER) AS admin_level, name "
        "FROM read_parquet(?) WHERE admin_level BETWEEN 0 AND ?",
        [path_to_uri(lookup_path), max_level],
    )


def global_spine_names(identity_paths: list[Path], country: str, max_level: int) -> pa.Table:
    """Keyed Admin 0..max_level names of one country from Global Baseline identities."""
    return _spine_name_table(
        f"SELECT loc_id, CAST(admin_level AS INTEGER) AS admin_level, name "
        f"FROM read_parquet({_path_list(identity_paths)}, union_by_name=True) "
        f"WHERE (loc_id = ? OR loc_id LIKE ?) AND admin_level BETWEEN 0 AND ?",
        [country, f"{country}-%", max_level],
    )


def place_alias_batch(paths, key_groups, name_forms):
    """Normalize one selected family once for a batch of unscoped names."""
    wanted = sorted({k for group in key_groups for k in group})
    columns = ", ".join(
        f"[{name_key_sql(name)}, {name_key_sql(name, transliterate=True)}] AS k{i}"
        for i, name in enumerate(("external_id", "short_name", "qualified_name"))
    )
    with lease_query_connection() as connection:
        rows = connection.execute(f"""
            WITH aliases AS (
                SELECT DISTINCT loc_id, external_id, source_vintage, anchor_loc_id FROM (
                    SELECT * FROM read_parquet({_path_list(paths)}, union_by_name=True)
                    UNION ALL BY NAME SELECT NULL::VARCHAR AS anchor_loc_id WHERE false
                ) WHERE lower(alias_type) LIKE '%name%' AND lower(alias_type) NOT LIKE '%\\_id' ESCAPE '\\'
            ), shortened AS (
                SELECT *, regexp_replace(regexp_replace(regexp_replace(trim(external_id), ?, '\\1', 'i'),
                    ?, '', 'i'), ?, '', 'i') AS short_name FROM aliases
            ), keyed AS (
                SELECT loc_id, external_id, source_vintage, anchor_loc_id, {columns}
                FROM (SELECT *, regexp_extract(short_name, ?, 1, 'i') AS qualified_name FROM shortened)
            )
            SELECT * FROM keyed WHERE list_has_any(list_concat(k0,k1,k2), ?)
        """, [*(name_forms[key] for key in ("compound", "qualifier", "suffix", "prefix")), wanted]).fetchall()
    result = {}
    for group in key_groups:
        matches = []
        for loc, name, vintage, anchor, *forms in rows:
            for rank, keys in enumerate(forms):
                if not set(group).isdisjoint(keys):
                    matches.append((loc, name, rank, vintage, anchor))
                    break
        result[group] = [row for row in matches if row[2] == 0] or matches
    return result


def place_name_alias_rows(
    paths: list[Path], keys: list[str], *, parent_loc_id: str | None = None,
    name_forms: dict[str, str], allow_short_forms: bool = True,
) -> list[tuple[str, str, int, str | None, str | None]]:
    """Rank published aliases ahead of short forms and qualified alternatives."""
    # Older partitions encode scope in the ID. Stable national keys carry
    # the reviewed browsing anchor separately, without asserting a legal parent.
    source = f"""(SELECT * FROM read_parquet({_path_list(paths)}, union_by_name=True)
                  UNION ALL BY NAME SELECT NULL::VARCHAR AS anchor_loc_id WHERE false)"""
    parent_filter = """AND (loc_id = ? OR starts_with(loc_id, ? || '-')
                        OR anchor_loc_id = ? OR starts_with(anchor_loc_id, ? || '-'))""" if parent_loc_id else ""
    parent_params = [parent_loc_id] * 4 if parent_loc_id else []
    checks = [
        f"(list_contains(keys, {name_key_sql(name)}) "
        f"OR list_contains(keys, {name_key_sql(name, transliterate=True)}))"
        for name in ("external_id", "short_name", "qualified_name")
    ]
    with lease_query_connection() as connection:
        exact = connection.execute(
            f"""WITH rules AS (SELECT ? AS keys)
                SELECT DISTINCT loc_id, external_id, 0 AS match_rank, source_vintage, anchor_loc_id
                FROM {source} CROSS JOIN rules
                WHERE lower(alias_type) LIKE '%name%'
                  AND lower(alias_type) NOT LIKE '%\\_id' ESCAPE '\\'
                  {parent_filter} AND {checks[0]}""",
            [list(keys), *parent_params],
        ).fetchall()
        if exact or not allow_short_forms:
            return exact
        return connection.execute(
            f"""WITH rules AS (
                    SELECT ? AS keys, ? AS qualifier, ? AS compound, ? AS suffix, ? AS prefix
                ), aliases AS (
                    SELECT DISTINCT loc_id, external_id, source_vintage, anchor_loc_id
                    FROM {source}
                    WHERE lower(alias_type) LIKE '%name%'
                      AND lower(alias_type) NOT LIKE '%\\_id' ESCAPE '\\'
                      {parent_filter}
                ), short_names AS (
                    SELECT *, regexp_replace(
                        regexp_replace(regexp_replace(trim(external_id), compound, '\\1', 'i'), qualifier, '', 'i'),
                        suffix, '', 'i'
                    ) AS short_name
                    FROM aliases CROSS JOIN rules
                ), ranked AS (
                    SELECT loc_id, external_id, source_vintage, anchor_loc_id,
                           CASE WHEN {checks[0]} THEN 0 WHEN {checks[1]} THEN 1
                                WHEN {checks[2]} THEN 2 END AS match_rank
                    FROM (
                        SELECT *, regexp_extract(short_name, prefix, 1, 'i') AS qualified_name FROM short_names
                    )
                )
                SELECT loc_id, external_id, match_rank, source_vintage, anchor_loc_id FROM ranked WHERE match_rank IS NOT NULL""",
            [list(keys), *(name_forms[key] for key in ("qualifier", "compound", "suffix", "prefix")), *parent_params],
        ).fetchall()
