"""Shared source-layout fallback decisions for disaster readers."""

from pathlib import Path

from mapmover.data_loading import get_source_path
from mapmover.duckdb_helpers import is_cloud_mode, parquet_available, parquet_columns


def source_file_or_fallback(source_id: str, filename: str, fallback: Path) -> Path:
    """Prefer the active catalog source when its file is available."""
    source = get_source_path(source_id) / filename
    return source if parquet_available(source) else fallback


def volcano_vei_column(path: Path) -> str | None:
    """Select the published or legacy VEI field for the same map filter."""
    columns = parquet_columns(path)
    return next((name for name in ("vei_max", "vei", "VEI") if name in columns), None)


def first_available_path(*paths: Path) -> Path | None:
    """Use the first local file, or the preferred path when cloud files cannot be probed locally."""
    if is_cloud_mode():
        return paths[0] if paths else None
    return next((path for path in paths if path.exists()), paths[0] if paths else None)


def release_data(event_path: Path, pack: str) -> Path | None:
    """Locate the companion tree within the same selected release."""
    source = Path(event_path).parent
    if source.parent.name == "sources" and source.parent.parent.name == "data":
        return source.parent.parent / "packs" / pack / "data"
    return None


def release_areas(event_path: Path, pack: str) -> Path | None:
    base = release_data(event_path, pack)
    if base is None:
        return None
    if pack == "floods" and event_path.parent.name == "noaa_storm_events_floods":
        return base / "sources/ncei_storm_flood/event_areas.parquet"
    return base / "locations/event_areas.parquet"
