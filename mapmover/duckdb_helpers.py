"""Reusable DuckDB helpers for parquet-backed runtime queries.

In local mode, all functions accept Path objects pointing to local parquet files.
In cloud mode, path_to_uri() converts local cache paths to s3:// URIs and the
DuckDB connection is configured with httpfs + object-storage credentials.
DuckDB fetches only the row groups it needs via HTTP range requests.
"""

from __future__ import annotations

import logging
import os
import threading
import queue
import time
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable

import pandas as pd

from .runtime_config import get_runtime_config
from .paths import get_data_plane_mode
from .catalog_surface import get_catalog_surface_override
from .mcp_execution import mcp_duckdb_query
from .runtime.published_artifacts import resolve_data_artifact_uri

import duckdb


logger = logging.getLogger(__name__)
_PARQUET_COLUMNS_CACHE: dict[str, tuple[tuple[int, int], set[str]]] = {}
_PARQUET_CLOUD_COLUMNS_CACHE: dict[str, tuple[float, set[str]]] = {}
_PARQUET_COLUMNS_CACHE_LOCK = threading.Lock()


DUCKDB_EVENT_SOURCES = {
    # Legacy pack-level event ids
    "earthquakes",
    "floods",
    "hurricanes",
    "landslides",
    "tornadoes",
    "tsunamis",
    "volcanoes",
    # Current pack-facing event source ids after disaster source cleanup
    "earthquakes_events",
    "tsunamis_events",
    "volcanoes_events",
    # Wildfire event sources remain split by upstream family rather than a single
    # shared events parquet, so keep the concrete event-capable ids here.
    "global_fire_atlas",
    "wildfires_usa",
    "can_wildfires",
}


def can_query_event_source(source_id: str) -> bool:
    return source_id in DUCKDB_EVENT_SOURCES


def hurricane_track_join_columns(available_columns: Iterable[str]) -> tuple[str, ...]:
    """Select storm metadata for track joins across published schema versions.

    Older storms.parquet releases omit prepared display lifecycle fields. Keep
    those fields when present, while allowing the tracks endpoint and warmer to
    serve the older published artifact.
    """
    available = set(available_columns)
    required = (
        "storm_id", "name", "year", "basin", "max_wind_kt",
        "min_pressure_mb", "max_category", "num_positions",
        "start_date", "end_date", "made_landfall",
    )
    optional = (
        "display_start_timestamp", "display_end_timestamp",
        "display_animation_kind",
    )
    return (*required, *(column for column in optional if column in available))


# ---------------------------------------------------------------------------
# Cloud / httpfs helpers
# ---------------------------------------------------------------------------

_LOCAL_CACHED_QUERY: ContextVar[bool] = ContextVar("local_cached_query", default=False)


@contextmanager
def local_cached_query_mode():
    """Read a downloaded MCP's verified local Parquet without cloud httpfs."""
    token = _LOCAL_CACHED_QUERY.set(True)
    try:
        yield
    finally:
        _LOCAL_CACHED_QUERY.reset(token)


def is_cloud_mode() -> bool:
    return get_data_plane_mode() == "cloud" and not _LOCAL_CACHED_QUERY.get()


def _allow_local_source_fallback() -> bool:
    if is_cloud_mode():
        return False
    override = get_catalog_surface_override()
    if override in {"published", "wip"}:
        return override == "wip"
    raw = str(os.environ.get("USE_WIP_CATALOG", "")).strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _get_s3_endpoint() -> str:
    """Return the R2/S3 endpoint without https:// prefix (as DuckDB expects)."""
    cloud_cfg = get_runtime_config().get("cloud", {})
    url = (os.environ.get("S3_ENDPOINT_URL", "").strip() or str(cloud_cfg.get("endpoint_url", "")).strip())
    if url.startswith("https://"):
        url = url[len("https://"):]
    elif url.startswith("http://"):
        url = url[len("http://"):]
    return url.rstrip("/")


def _get_data_root() -> Path:
    from .paths import DATA_ROOT
    return DATA_ROOT


def path_to_uri(local_path: Path) -> str:
    """Convert a local data path to an s3:// URI in cloud mode, or a local path string in local mode."""
    if not is_cloud_mode():
        return str(local_path)

    if _allow_local_source_fallback() and local_path.exists():
        return str(local_path)

    data_root = _get_data_root()

    try:
        # Do not hydrate large parquet inputs merely to execute a selective
        # DuckDB query.  Hydrating a 100+ MB country spine turns an exact
        # loc_id lookup into a full object download and can consume the entire
        # hosted response budget.  DuckDB/httpfs is explicitly configured for
        # remote range reads, so keep larger files authoritative in object
        # storage and hydrate only small, repeatedly reused query artifacts.
        max_query_cache_bytes = max(
            0,
            int(float(os.environ.get("PUBLISHED_ARTIFACT_CACHE_QUERY_MAX_FILE_MB", "32")) * 1024 * 1024),
        )
        return resolve_data_artifact_uri(
            local_path,
            data_root=data_root,
            lane="active",
            max_bytes=max_query_cache_bytes,
        )
    except ValueError:
        pass

    # Fallback: use the path as-is (shouldn't normally happen)
    return str(local_path)


def parquet_available(path: Path) -> bool:
    """Return True if the parquet file is accessible.
    In cloud mode, always returns True (DuckDB will raise if the file is missing remotely).
    In local mode, checks if the file exists on disk.
    """
    if is_cloud_mode():
        return path.exists() or True
    return path.exists()


def _configure_httpfs(con) -> None:
    """Configure object-storage access via httpfs on an existing connection."""
    # httpfs is installed with the engine at build time (Dockerfile, venv setup).
    con.execute("LOAD httpfs")
    endpoint = _get_s3_endpoint()
    if endpoint:
        con.execute(f"SET s3_endpoint='{endpoint}'")
    key = os.environ.get("AWS_ACCESS_KEY_ID", "").strip()
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY", "").strip()
    token = os.environ.get("AWS_SESSION_TOKEN", "").strip()
    if not (key and secret):
        try:
            import boto3
            credentials = boto3.Session().get_credentials()
            if credentials is not None:
                frozen = credentials.get_frozen_credentials()
                key, secret, token = frozen.access_key or "", frozen.secret_key or "", frozen.token or ""
        except Exception:
            pass
    region = os.environ.get("AWS_DEFAULT_REGION", "auto").strip() or "auto"
    if key:
        con.execute(f"SET s3_access_key_id='{key.replace(chr(39), chr(39) * 2)}'")
    if secret:
        con.execute(f"SET s3_secret_access_key='{secret.replace(chr(39), chr(39) * 2)}'")
    if token:
        con.execute(f"SET s3_session_token='{token.replace(chr(39), chr(39) * 2)}'")
    con.execute(f"SET s3_region='{region}'")
    con.execute("SET s3_url_style='path'")
    # Cache parquet footer/metadata globally across connections - eliminates
    # repeated HTTP HEAD+range requests for the same files on each new connection.
    con.execute("SET enable_http_metadata_cache=true")
    con.execute("SET http_keep_alive=true")


def _configure_common_runtime_settings(con) -> None:
    """Apply shared runtime safety settings to any DuckDB connection."""
    # Published timestamps are UTC; cast calendar-year filters in UTC.
    con.execute("SET TimeZone='UTC'")
    # Cap DuckDB's internal buffer pool so it doesn't grow unbounded under load.
    # Adjust DUCKDB_MEMORY_LIMIT env var to tune (default: 512MB).
    mem_limit = os.environ.get("DUCKDB_MEMORY_LIMIT", "512MB")
    con.execute(f"SET memory_limit='{mem_limit}'")
    # Constrained containers pay memory per active scan thread.  Two threads
    # retain useful parallelism without multiplying buffers up to the 488 MB
    # Railway ceiling; deployments with more headroom can opt upward.
    thread_count = max(1, int(os.environ.get("DUCKDB_THREADS", "2")))
    con.execute(f"SET threads={thread_count}")
    # SQL result order is never a storage contract here (callers that require
    # order use ORDER BY). Disabling preservation allows DuckDB to stream and
    # spill bounded queries instead of retaining insertion-order buffers.
    con.execute("SET preserve_insertion_order=false")


def build_guarded_connection(
    *,
    database: str = ":memory:",
    configure_cloud: bool | None = None,
):
    """Create a DuckDB connection with the shared runtime safety settings."""
    con = duckdb.connect(database=database)
    _configure_common_runtime_settings(con)
    if configure_cloud is None:
        configure_cloud = is_cloud_mode()
    if configure_cloud:
        _configure_httpfs(con)
    return con


# ---------------------------------------------------------------------------
# Thread-local connection pool
# ---------------------------------------------------------------------------
#
# Each worker thread keeps one fully-configured DuckDB connection that
# persists across queries. This eliminates per-query connection setup
# (LOAD httpfs + credentials + memory limit) which dominates "cheap"
# filter queries in cloud mode.
#
# Why thread-local instead of one shared connection + cursor():
#
#   - DuckDB cursor() shares the database and globally-scoped settings,
#     but session-scoped settings (notably s3_endpoint and httpfs
#     credentials in 1.5.0) do NOT propagate. A 2026-04-27 deploy of a
#     shared-primary design caused production 500s because cursors hit
#     the default AWS endpoint instead of R2.
#   - Thread-local sidesteps the scoping question entirely. Each
#     connection is fully configured by _configure_httpfs at creation
#     and never relies on inheritance.
#
# Trade-offs:
#
#   - Connection setup is paid once per worker thread (typically 5-40
#     threads in uvicorn), not once per process. Small upfront cost,
#     no per-query cost after that.
#   - Each thread keeps its own HTTP metadata cache. Caches do not
#     share across threads. Within ~10-20 queries on a thread, all hot
#     parquets are warm in that thread's cache.
#   - A bad query is isolated to its connection; recovery clears the
#     thread-local entry so the next call rebuilds.

_thread_state = threading.local()
_THREAD_CONNECTION_GENERATION = 0
_THREAD_CONNECTION_GENERATION_LOCK = threading.Lock()
_QUERY_POOL_SIZE = max(1, min(16, int(os.environ.get("DUCKDB_QUERY_POOL_SIZE", "6"))))
_QUERY_POOL: queue.LifoQueue = queue.LifoQueue(maxsize=_QUERY_POOL_SIZE)
_QUERY_POOL_CREATED = 0
_QUERY_POOL_LOCK = threading.Lock()
_QUERY_POOL_GENERATION = 0
_QUERY_POOL_ACTIVITY_LOCK = threading.Lock()
_QUERY_POOL_ACTIVITY = {
    "active": 0, "active_high_water": 0, "acquisitions": 0,
    "releases": 0, "discards": 0, "wait_count": 0,
    "wait_seconds_total": 0.0, "wait_seconds_max": 0.0, "timeouts": 0,
}


def _record_pool_acquire(wait_seconds: float) -> None:
    with _QUERY_POOL_ACTIVITY_LOCK:
        activity = _QUERY_POOL_ACTIVITY
        activity["active"] += 1
        activity["active_high_water"] = max(activity["active_high_water"], activity["active"])
        activity["acquisitions"] += 1
        if wait_seconds > 0.001:
            activity["wait_count"] += 1
            activity["wait_seconds_total"] += wait_seconds
            activity["wait_seconds_max"] = max(activity["wait_seconds_max"], wait_seconds)


def _record_pool_release(*, discard: bool) -> None:
    with _QUERY_POOL_ACTIVITY_LOCK:
        activity = _QUERY_POOL_ACTIVITY
        activity["active"] = max(0, activity["active"] - 1)
        activity["releases"] += 1
        if discard:
            activity["discards"] += 1


def query_pool_activity_status() -> dict:
    """Return cheap lifetime occupancy counters; no connection or SQL is touched."""
    with _QUERY_POOL_ACTIVITY_LOCK:
        activity = dict(_QUERY_POOL_ACTIVITY)
    activity["wait_seconds_total"] = round(float(activity["wait_seconds_total"]), 6)
    activity["wait_seconds_max"] = round(float(activity["wait_seconds_max"]), 6)
    activity.update({
        "capacity": _QUERY_POOL_SIZE,
        "created": _QUERY_POOL_CREATED,
        "idle": _QUERY_POOL.qsize(),
        "generation": _QUERY_POOL_GENERATION,
    })
    return activity


def _acquire_query_connection():
    global _QUERY_POOL_CREATED
    started = time.monotonic()
    try:
        con, generation = _QUERY_POOL.get_nowait()
        if generation != _QUERY_POOL_GENERATION:
            _release_query_connection(con, generation=generation, discard=True, leased=False)
            return _acquire_query_connection()
        _record_pool_acquire(time.monotonic() - started)
        return con, generation
    except queue.Empty:
        with _QUERY_POOL_LOCK:
            if _QUERY_POOL_CREATED < _QUERY_POOL_SIZE:
                _QUERY_POOL_CREATED += 1
                try:
                    result = (_build_thread_connection(), _QUERY_POOL_GENERATION)
                    _record_pool_acquire(time.monotonic() - started)
                    return result
                except Exception:
                    _QUERY_POOL_CREATED -= 1
                    raise
        try:
            result = _QUERY_POOL.get(timeout=30)
        except queue.Empty:
            with _QUERY_POOL_ACTIVITY_LOCK:
                _QUERY_POOL_ACTIVITY["timeouts"] += 1
            raise
        _record_pool_acquire(time.monotonic() - started)
        return result


def _release_query_connection(
    con, *, generation: int, discard: bool = False, leased: bool = True,
) -> None:
    global _QUERY_POOL_CREATED
    effective_discard = discard or generation != _QUERY_POOL_GENERATION
    if leased:
        _record_pool_release(discard=effective_discard)
    if effective_discard:
        try:
            con.close()
        except Exception:
            pass
        with _QUERY_POOL_LOCK:
            _QUERY_POOL_CREATED = max(0, _QUERY_POOL_CREATED - 1)
        return
    _QUERY_POOL.put((con, generation))


def _build_thread_connection():
    """Create and fully configure a DuckDB connection for the current thread."""
    return build_guarded_connection(database=":memory:")


def _get_thread_connection():
    """Return this thread's DuckDB connection, creating it on first use."""
    con = getattr(_thread_state, "con", None)
    generation = getattr(_thread_state, "generation", -1)
    if con is None or generation != _THREAD_CONNECTION_GENERATION:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        con = _build_thread_connection()
        _thread_state.con = con
        _thread_state.generation = _THREAD_CONNECTION_GENERATION
    return con


def _drop_thread_connection() -> None:
    """Drop the current thread's connection; the next query rebuilds.

    Called when an exception suggests the connection may be in a bad state
    (e.g. transport-level error, broken pipe). Cursor-style query errors
    are rare to non-existent here because we use the connection directly.
    """
    con = getattr(_thread_state, "con", None)
    if con is not None:
        try:
            con.close()
        except Exception:
            pass
        _thread_state.con = None
        _thread_state.generation = -1


def reset_thread_connection_pool() -> int:
    """Invalidate all pooled thread-local DuckDB connections.

    The current thread drops immediately. Other worker threads lazily rebuild
    their connection on the next query when they observe the bumped generation.
    """
    global _THREAD_CONNECTION_GENERATION, _QUERY_POOL_CREATED, _QUERY_POOL_GENERATION
    with _THREAD_CONNECTION_GENERATION_LOCK:
        _THREAD_CONNECTION_GENERATION += 1
        generation = _THREAD_CONNECTION_GENERATION
    _drop_thread_connection()
    with _QUERY_POOL_LOCK:
        _QUERY_POOL_GENERATION += 1
        drained = 0
        while True:
            try:
                pooled, _ = _QUERY_POOL.get_nowait()
            except queue.Empty:
                break
            drained += 1
            try:
                pooled.close()
            except Exception:
                pass
        _QUERY_POOL_CREATED = max(0, _QUERY_POOL_CREATED - drained)
    return generation


# ---------------------------------------------------------------------------
# Core query runners
# ---------------------------------------------------------------------------

def _looks_like_connection_error(exc: BaseException) -> bool:
    """Heuristic: distinguish transport-level errors from query-level errors.

    Query errors (bad SQL, missing column, type mismatch) leave the
    connection healthy and we keep it pooled. Transport errors (broken
    socket, R2 reachability problems) suggest the connection state is
    suspect; drop and rebuild on the next call.
    """
    name = type(exc).__name__
    if name in {"IOException", "HTTPException", "ConnectionException"}:
        return True
    msg = str(exc).lower()
    return any(s in msg for s in ("broken pipe", "connection reset", "connection refused"))


class _QueryConnectionLease:
    """Close-compatible lease over the shared local/cloud query pools."""

    def __init__(self, connection, generation: int | None) -> None:
        self._connection = connection
        self._generation = generation
        self._discard = False
        self._closed = False

    def execute(self, *args, **kwargs):
        try:
            with mcp_duckdb_query(self._connection):
                return self._connection.execute(*args, **kwargs)
        except Exception as exc:
            if _looks_like_connection_error(exc):
                self._discard = True
            raise

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._generation is not None:
            _release_query_connection(
                self._connection, generation=self._generation, discard=self._discard,
            )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, _traceback) -> None:
        if exc is not None and _looks_like_connection_error(exc):
            self._discard = True
        self.close()


def lease_query_connection() -> _QueryConnectionLease:
    """Lease a configured connection for a multi-statement bounded query."""
    if not is_cloud_mode():
        return _QueryConnectionLease(_get_thread_connection(), None)
    connection, generation = _acquire_query_connection()
    return _QueryConnectionLease(connection, generation)


def _execute_df(con, sql: str, params: list, *, raw_geoparquet: bool = False) -> pd.DataFrame:
    with mcp_duckdb_query(con):
        if not raw_geoparquet:
            return con.execute(sql, params).df()
        con.execute("SET enable_geoparquet_conversion=false")
        try:
            return con.execute(sql, params).df()
        finally:
            con.execute("SET enable_geoparquet_conversion=true")


def _execute_rows(con, sql: str, params: list, *, raw_geoparquet: bool = False,
                  max_threads: int | None = None) -> list[tuple]:
    with mcp_duckdb_query(con):
        prior_threads = None
        if max_threads is not None:
            prior_threads = con.execute("SELECT current_setting('threads')").fetchone()[0]
            con.execute("SET threads = ?", [min(prior_threads, max_threads)])
        try:
            if raw_geoparquet:
                con.execute("SET enable_geoparquet_conversion=false")
            return con.execute(sql, params).fetchall()
        finally:
            if raw_geoparquet:
                con.execute("SET enable_geoparquet_conversion=true")
            if prior_threads is not None:
                con.execute("SET threads = ?", [prior_threads])


def run_df(sql: str, params: list, *, raw_geoparquet: bool = False) -> pd.DataFrame:
    if not is_cloud_mode():
        con = _get_thread_connection()
        return _execute_df(con, sql, params, raw_geoparquet=raw_geoparquet)
    con, generation = _acquire_query_connection()
    discard = False
    try:
        return _execute_df(con, sql, params, raw_geoparquet=raw_geoparquet)
    except Exception as exc:
        if _looks_like_connection_error(exc):
            discard = True
        raise
    finally:
        _release_query_connection(con, generation=generation, discard=discard)


def run_rows(sql: str, params: list, *, raw_geoparquet: bool = False,
             max_threads: int | None = None) -> list[tuple]:
    if not is_cloud_mode():
        con = _get_thread_connection()
        return _execute_rows(con, sql, params, raw_geoparquet=raw_geoparquet, max_threads=max_threads)
    con, generation = _acquire_query_connection()
    discard = False
    try:
        return _execute_rows(con, sql, params, raw_geoparquet=raw_geoparquet, max_threads=max_threads)
    except Exception as exc:
        if _looks_like_connection_error(exc):
            discard = True
        raise
    finally:
        _release_query_connection(con, generation=generation, discard=discard)


def _normalize_ts_for_duckdb(val: str | None) -> str | None:
    """Convert a ms-epoch timestamp string to an ISO datetime string for DuckDB.

    DuckDB's CAST(? AS TIMESTAMP) rejects raw millisecond integers like
    '1735718400000'. Detect them (>10 digits, all numeric) and convert to
    'YYYY-MM-DD HH:MM:SS' in UTC which DuckDB handles fine.
    """
    if val is None:
        return None
    s = str(val).strip()
    if s.lstrip("-").isdigit() and len(s) > 10:
        from datetime import datetime, timezone
        return datetime.fromtimestamp(int(s) / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return val


def parquet_columns(parquet_path: Path, *, raw_geoparquet: bool = False) -> set[str]:
    cloud_mode = is_cloud_mode()
    if not cloud_mode:
        if not parquet_path.exists():
            return set()
        try:
            stat = parquet_path.stat()
            signature = (int(stat.st_mtime_ns), int(stat.st_size))
            cache_key = f"{parquet_path.resolve()}|raw={int(raw_geoparquet)}"
        except OSError:
            return set()
        with _PARQUET_COLUMNS_CACHE_LOCK:
            cached = _PARQUET_COLUMNS_CACHE.get(cache_key)
            if cached and cached[0] == signature:
                return set(cached[1])
    else:
        cache_key = "|".join((
            os.environ.get("S3_BUCKET", ""),
            os.environ.get("S3_PREFIX", ""),
            os.environ.get("S3_PUBLISHED_PREFIX", ""),
            str(parquet_path),
            f"raw={int(raw_geoparquet)}",
        ))
        try:
            cache_seconds = max(1, int(os.environ.get("PARQUET_SCHEMA_CACHE_SECONDS", "300")))
        except ValueError:
            cache_seconds = 300
        now = time.monotonic()
        with _PARQUET_COLUMNS_CACHE_LOCK:
            cached = _PARQUET_CLOUD_COLUMNS_CACHE.get(cache_key)
            if cached and cached[0] > now:
                return set(cached[1])
    uri = path_to_uri(parquet_path)
    rows = run_rows(
        "DESCRIBE SELECT * FROM read_parquet(?)", [uri], raw_geoparquet=raw_geoparquet
    )
    columns = {row[0] for row in rows}
    with _PARQUET_COLUMNS_CACHE_LOCK:
        if not cloud_mode:
            _PARQUET_COLUMNS_CACHE[cache_key] = (signature, set(columns))
        else:
            _PARQUET_CLOUD_COLUMNS_CACHE[cache_key] = (now + cache_seconds, set(columns))
    return columns


def clear_parquet_metadata_cache() -> None:
    """Discard cached local signatures and cloud schemas after an activation change."""
    with _PARQUET_COLUMNS_CACHE_LOCK:
        _PARQUET_COLUMNS_CACHE.clear()
        _PARQUET_CLOUD_COLUMNS_CACHE.clear()


def quote_ident(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


# ---------------------------------------------------------------------------
# Path resolution
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# In-memory TTL response cache
# Caches DataFrames from slow default GeoJSON queries so cold-start fetches
# from R2 do not block every incoming request.
# ---------------------------------------------------------------------------

_CACHE_LOCK = threading.Lock()
_CACHE: dict[str, tuple[pd.DataFrame, float]] = {}  # key -> (df, expires_at)

DEFAULT_CACHE_TTL = int(os.environ.get("DUCKDB_CACHE_TTL", "300"))  # seconds

def select_rows(
    parquet_path: Path,
    *,
    columns: Iterable[str] | None = None,
    exact_filters: dict | None = None,
    in_filters: dict | None = None,
    compare_filters: list[tuple[str, str, object]] | None = None,
    starts_with_filters: dict | None = None,
    order_by: str | None = None,
    limit: int | None = None,
    raw_geoparquet: bool = False,
) -> pd.DataFrame:
    if duckdb is None or not parquet_available(parquet_path):
        return pd.DataFrame()

    uri = path_to_uri(parquet_path)
    available_cols = parquet_columns(parquet_path, raw_geoparquet=raw_geoparquet)
    selected = [c for c in (columns or []) if c in available_cols]
    select_expr = ", ".join(quote_ident(c) for c in selected) if selected else "*"

    requested_filter_columns = {
        *(exact_filters or {}).keys(),
        *(in_filters or {}).keys(),
        *(starts_with_filters or {}).keys(),
        *(column for column, _operator, _value in (compare_filters or [])),
    }
    missing_filter_columns = sorted(requested_filter_columns - available_cols)
    if missing_filter_columns:
        raise ValueError(
            f"Parquet filter column(s) are absent from {parquet_path}: "
            + ", ".join(missing_filter_columns)
        )

    where: list[str] = []
    params: list = [uri]

    for col, value in (exact_filters or {}).items():
        if col in available_cols and value is not None:
            where.append(f"{quote_ident(col)} = ?")
            params.append(value)

    for col, values in (in_filters or {}).items():
        values = [v for v in (values or []) if v is not None]
        if not values:
            return pd.DataFrame(columns=selected or list(available_cols))
        placeholders = ", ".join("?" for _ in values)
        where.append(f"{quote_ident(col)} IN ({placeholders})")
        params.extend(values)

    for col, op, value in (compare_filters or []):
        if col not in available_cols or value is None:
            continue
        if op not in {"=", "!=", ">", ">=", "<", "<="}:
            continue
        where.append(f"{quote_ident(col)} {op} ?")
        params.append(value)

    for col, prefix in (starts_with_filters or {}).items():
        if col in available_cols and prefix is not None:
            where.append(f"starts_with({quote_ident(col)}, ?)")
            params.append(prefix)

    sql = f"SELECT {select_expr} FROM read_parquet(?)"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if order_by and order_by in available_cols:
        sql += f" ORDER BY {quote_ident(order_by)} ASC NULLS LAST"
    if limit is not None and int(limit) > 0:
        sql += " LIMIT ?"
        params.append(int(limit))
    return run_df(sql, params, raw_geoparquet=raw_geoparquet)


def get_default_preload_year_window(relative_years: int = 10) -> tuple[int, int]:
    current_year = datetime.now(timezone.utc).year
    start_year = max(1900, current_year - max(1, relative_years) + 1)
    return start_year, current_year


def get_default_preload_range_bounds(relative_years: int = 10) -> tuple[datetime, datetime, datetime, datetime]:
    start_year, end_year = get_default_preload_year_window(relative_years)
    return (
        datetime(start_year - 1, 12, 30, 0, 0, 0, tzinfo=timezone.utc),
        datetime(start_year, 1, 2, 23, 59, 59, tzinfo=timezone.utc),
        datetime(end_year, 12, 30, 0, 0, 0, tzinfo=timezone.utc),
        datetime(end_year + 1, 1, 2, 23, 59, 59, tzinfo=timezone.utc),
    )


def cache_get(key: str) -> pd.DataFrame | None:
    """Return cached DataFrame if still valid, else None.

    Non-permanent entries get a sliding TTL: each hit extends expiry by DEFAULT_CACHE_TTL.
    Permanent entries (expires_at == inf) are never expired or extended.
    """
    now = time.monotonic()
    with _CACHE_LOCK:
        entry = _CACHE.get(key)
        if entry is None:
            return None
        df, expires_at = entry
        if now > expires_at:
            _CACHE.pop(key, None)
            return None
        # Slide expiry window on access for non-permanent entries
        if expires_at != float("inf"):
            _CACHE[key] = (df, now + DEFAULT_CACHE_TTL)
    return df


def cache_set(key: str, df: pd.DataFrame, ttl: int | None = None, permanent: bool = False) -> None:
    """Store a DataFrame in the cache.

    permanent=True: entry never expires (used for prewarmed base data).
    ttl: seconds until expiry; defaults to DEFAULT_CACHE_TTL if not permanent.
    """
    expires_at = float("inf") if permanent else time.monotonic() + (ttl if ttl is not None else DEFAULT_CACHE_TTL)
    with _CACHE_LOCK:
        _CACHE[key] = (df, expires_at)


def cache_clear(prefix: str | None = None) -> None:
    """Clear all cache entries, or only those whose key starts with prefix."""
    with _CACHE_LOCK:
        if prefix is None:
            _CACHE.clear()
        else:
            for k in list(_CACHE):
                if k.startswith(prefix):
                    del _CACHE[k]


def make_cache_key(source: str, **params) -> str:
    """Build a cache key from a source name and request params.

    Only non-None values are included. Sorted so key is stable regardless of
    argument order. Use the same helper in both the pre-warmer and route
    handlers so keys always match.

    Example:
        make_cache_key("floods", year=2021, include_geometry=True)
        -> "floods:include_geometry:True:year:2021"
    """
    relevant = {k: v for k, v in params.items() if v is not None and v is not False}

    def cache_value(value: object) -> str:
        # FastAPI parses query thresholds as floats while metadata/prewarm
        # defaults are often authored as integers. They represent the same
        # request and must address the same cache entry (500 == 500.0).
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
        return str(value)

    parts = [source] + [f"{key}:{cache_value(value)}" for key, value in sorted(relevant.items())]
    return ":".join(parts)


def _parse_cache_range_ts(value: str | None) -> datetime | None:
    if value is None:
        return None
    try:
        s = str(value).strip()
        if s.lstrip("-").isdigit():
            return datetime.fromtimestamp(int(s) / 1000.0, tz=timezone.utc)
        dt = pd.to_datetime(s, utc=True)
        if pd.isna(dt):
            return None
        return dt.to_pydatetime()
    except Exception:
        return None


def is_default_preload_range(start: str | None, end: str | None) -> bool:
    """Return True for the frontend's default multi-year disaster preload window.

    Allows a little slack around midnight boundaries so browser timezone
    differences still map to the same warm cache bucket.
    """
    start_dt = _parse_cache_range_ts(start)
    end_dt = _parse_cache_range_ts(end)
    if start_dt is None or end_dt is None:
        return False
    preload_start_lower, preload_start_upper, preload_end_lower, preload_end_upper = get_default_preload_range_bounds()
    return preload_start_lower <= start_dt <= preload_start_upper and preload_end_lower <= end_dt <= preload_end_upper


def make_preload_cache_key(source: str, **params) -> str:
    """Canonical cache key for the frontend's rolling disaster preload workflow.

    The slice is permanent for the lifetime of a runtime process, so its key
    includes the computed UTC-year window.  A process that survives New Year
    therefore builds a fresh slice instead of treating last year's ten-year
    DataFrame as coverage for the new rolling window.
    """
    start_year, end_year = get_default_preload_year_window(relative_years=10)
    return make_cache_key(
        source,
        preset="preload_default_10_years",
        window_start_year=start_year,
        window_end_year=end_year,
        **params,
    )


def select_compatible_preload_slice(
    cache_key: str,
    *,
    start: str | None = None,
    end: str | None = None,
    time_column: str = "timestamp",
) -> pd.DataFrame | None:
    """Return a narrower time slice from a compatible held preload DataFrame.

    Callers must construct ``cache_key`` from the exact compatible source and
    filter profile. This helper deliberately knows only time containment: it
    must never treat a cache built with restrictive predicates as a response to
    a broader query. ``None`` means no compatible held DataFrame is available;
    an empty DataFrame means the compatible cache proved the requested interval
    has no rows.
    """
    cached = cache_get(cache_key)
    if cached is None:
        return None
    if start is None and end is None:
        return cached.copy()
    if time_column not in cached.columns:
        return None

    try:
        timestamps = pd.to_datetime(cached[time_column], errors="coerce", utc=True)

        def parse_bound(value: str | None):
            if value is None:
                return None
            raw = str(value).strip()
            if raw.lstrip("-").isdigit() and len(raw) > 10:
                return pd.to_datetime(int(raw), unit="ms", utc=True)
            return pd.to_datetime(raw, utc=True)

        start_ts = parse_bound(start)
        end_ts = parse_bound(end)
        mask = timestamps.notna()
        if start_ts is not None:
            mask &= timestamps >= start_ts
        if end_ts is not None:
            mask &= timestamps <= end_ts
        return cached.loc[mask].copy()
    except Exception as exc:
        logger.warning("Could not slice compatible preload cache %s: %s", cache_key, exc)
        return None


# ---------------------------------------------------------------------------
# Startup pre-warmer
# Runs the expensive default queries for each disaster source so the DuckDB
# http metadata cache and our in-memory DataFrame cache are both populated
# before the first user request arrives.
# ---------------------------------------------------------------------------


