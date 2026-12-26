"""Disaster event and observation readers shared by map routes and MCP."""

from __future__ import annotations

import json
from pathlib import Path
import re

import pandas as pd

from mapmover.data_loading import get_source_path

from mapmover.disaster_filters import get_affected_event_ids
from mapmover.duckdb_helpers import is_cloud_mode, parquet_available, parquet_columns
from mapmover.paths import COUNTRIES_DIR, GLOBAL_DIR
from mapmover.queries.disaster_columns import (
    EARTHQUAKE_EVENT_COLUMNS, TSUNAMI_RUNUP_COLUMNS, TORNADO_EVENT_COLUMNS,
    WILDFIRE_EVENT_RECORD_COLUMNS, WILDFIRE_PROGRESSION_COLUMNS,
)
from mapmover.queries.disaster_frames import ensure_year_column
from mapmover.queries.disaster_paths import first_available_path, source_file_or_fallback
from mapmover.queries.events import select_earthquake_event_slice
from mapmover.queries.tables import select_rows, select_rows_by_exact_value


# earthquakes
def _earthquake_events_path():
    """Use the active catalog's source layout, with legacy data as fallback."""
    return source_file_or_fallback("earthquakes_events", "events.parquet", GLOBAL_DIR / "disasters/earthquakes/events.parquet")


def _load_earthquakes_duckdb(
    *,
    year: int = None,
    start: str = None,
    end: str = None,
    min_magnitude: float = None,
    limit: int = None,
    loc_prefix: str = None,
    affected_loc_id: str = None,
    sequence_id: str = None,
    event_id: str = None,
    source_event_id: str = None,
    mainshock_id: str = None,
    columns=None,
) -> pd.DataFrame:
    """Load filtered earthquake rows via DuckDB."""
    events_path = _earthquake_events_path()
    if not parquet_available(events_path):
        return pd.DataFrame()
    event_ids = None
    if affected_loc_id is not None:
        event_ids = sorted(get_affected_event_ids("earthquakes", affected_loc_id))
    return select_earthquake_event_slice(
        events_path,
        columns=columns or EARTHQUAKE_EVENT_COLUMNS,
        year=year,
        start=start,
        end=end,
        min_magnitude=min_magnitude,
        loc_prefix=loc_prefix,
        sequence_id=sequence_id,
        event_id=event_id,
        source_event_id=source_event_id,
        mainshock_id=mainshock_id,
        event_ids=event_ids,
        limit=limit,
    )


def _load_earthquake_event_row(event_id: str) -> pd.DataFrame:
    return _load_earthquakes_duckdb(event_id=event_id)


def _load_earthquake_source_event_row(source_event_id: str) -> pd.DataFrame:
    events_path = _earthquake_events_path()
    if "source_event_id" not in parquet_columns(events_path):
        return pd.DataFrame()
    return _load_earthquakes_duckdb(source_event_id=source_event_id)


def _resolve_aftershock_anchor_event_id(event_id: str) -> tuple[str | None, str | None, pd.DataFrame]:
    main_df = _load_earthquake_event_row(event_id)
    if len(main_df) == 0:
        main_df = _load_earthquake_source_event_row(event_id)
    if len(main_df) == 0:
        return None, None, main_df

    seed_row = main_df.iloc[0]
    mainshock_id = seed_row.get("mainshock_id")
    if pd.notna(mainshock_id) and mainshock_id:
        anchor_df = _load_earthquake_event_row(str(mainshock_id))
        if len(anchor_df) == 0:
            anchor_df = _load_earthquake_source_event_row(str(mainshock_id))
        if len(anchor_df) > 0:
            return str(anchor_df.iloc[0]["event_id"]), str(mainshock_id), anchor_df
    anchor = main_df.iloc[0]
    source_id = anchor.get("source_event_id")
    return str(anchor["event_id"]), str(source_id) if pd.notna(source_id) and source_id else str(anchor["event_id"]), main_df


def load_earthquake_aftershock_rows(event_id: str, min_magnitude: float = None, *, limit: int | None = None):
    """Read one anchored aftershock sequence for both map and MCP."""
    events_path = _earthquake_events_path()
    if not parquet_available(events_path):
        return None
    anchor_event_id, anchor_source_id, mainshock_df = _resolve_aftershock_anchor_event_id(event_id)
    if not anchor_event_id or mainshock_df.empty:
        return None
    if limit is None:
        aftershocks_df = _load_earthquakes_duckdb(mainshock_id=anchor_source_id, min_magnitude=min_magnitude)
        if anchor_source_id != anchor_event_id:
            alternate_df = _load_earthquakes_duckdb(mainshock_id=anchor_event_id, min_magnitude=min_magnitude)
            aftershocks_df = pd.concat([aftershocks_df, alternate_df], ignore_index=True)
    else:
        aftershocks_df = select_rows(
            events_path, columns=EARTHQUAKE_EVENT_COLUMNS,
            in_filters={"mainshock_id": list(dict.fromkeys((anchor_source_id, anchor_event_id)))},
            compare_filters=[("magnitude", ">=", min_magnitude)] if min_magnitude is not None else None,
            order_by="timestamp", limit=limit,
        )
    result_df = pd.concat([mainshock_df, aftershocks_df], ignore_index=True)
    if min_magnitude is not None:
        result_df = result_df[(result_df["event_id"] == anchor_event_id) | (result_df["magnitude"] >= min_magnitude)]
    result_df = ensure_year_column(result_df.drop_duplicates(subset=["event_id"]))
    return anchor_event_id, result_df.sort_values("timestamp", kind="stable", na_position="last")


# tsunamis
def _tsunami_file(name: str, *, event_path=None):
    folder = event_path.parent if event_path is not None else get_source_path("tsunamis_events")
    if folder is None:
        return GLOBAL_DIR / "disasters/tsunamis" / name
    if name == "runups.parquet" and folder.parts[-3:] == ("data", "sources", "tsunamis_events"):
        # The public event view and NOAA observations share a release root.
        return folder.parent.parent / "packs/tsunamis/data/sources/noaa_ncei_hazel" / name
    return folder / name


def tsunami_runups_available(*, event_path=None) -> bool:
    return parquet_available(_tsunami_file("runups.parquet", event_path=event_path))


def load_tsunami_runup_rows(event_id: str, *, limit: int | None = None, event_path=None):
    """Project the released NOAA observations or a legacy flat table."""
    frame = select_rows(
        _tsunami_file("runups.parquet", event_path=event_path),
        exact_filters={"event_id": event_id},
        columns=(*TSUNAMI_RUNUP_COLUMNS, "source_country", "source_location_name",
                 "source_lat", "source_lon", "source_record_json"),
        order_by=("timestamp", "runup_id"), limit=limit,
    )
    for source, label in (("source_country", "country"), ("source_location_name", "location"),
                          ("source_lat", "latitude"), ("source_lon", "longitude")):
        if source in frame:
            values = frame.pop(source)
            frame[label] = frame[label].fillna(values) if label in frame else values
    if "source_record_json" in frame:
        records = frame.pop("source_record_json").map(json.loads)
        for key, label in (("runupHt", "water_height_m"), ("distFromSource", "dist_from_source_km"),
                           ("typeMeasurementId", "measurement_type_id"), ("deaths", "deaths")):
            if label not in frame:
                frame[label] = records.map(lambda record: record.get(key))
    return frame


# tornadoes
def load_tornado_sequence_rows(event_id: str):
    """Read one storm-system sequence for map and MCP projections."""
    import pandas as pd

    events_path = GLOBAL_DIR / "disasters/tornadoes/events.parquet"
    seed = select_rows_by_exact_value(events_path, "event_id", str(event_id), columns=TORNADO_EVENT_COLUMNS)
    if seed.empty:
        return None
    seed_row = seed.iloc[0]
    sequence_id = seed_row.get("sequence_id")
    if pd.isna(sequence_id) or sequence_id is None:
        sequence_df = seed.copy()
    else:
        sequence_df = select_rows_by_exact_value(events_path, "sequence_id", sequence_id, columns=TORNADO_EVENT_COLUMNS, order_by="sequence_position")
    if "sequence_position" in sequence_df.columns and sequence_df["sequence_position"].notna().any():
        sequence_df = sequence_df.sort_values("sequence_position")
    elif "timestamp" in sequence_df.columns:
        sequence_df = sequence_df.sort_values("timestamp")
    if "year" not in sequence_df.columns and "timestamp" in sequence_df.columns:
        sequence_df["timestamp"] = pd.to_datetime(sequence_df["timestamp"], errors="coerce")
        sequence_df["year"] = sequence_df["timestamp"].dt.year
    return seed_row, sequence_id, sequence_df


# wildfires
WILDFIRE_SUMMARY_SOURCES = (
    ("global_fire_atlas", GLOBAL_DIR / "disasters/wildfires/events.parquet"),
    ("wildfires_usa", GLOBAL_DIR / "disasters/wildfires/sources/usa/fires_enriched.parquet"),
    ("can_wildfires", GLOBAL_DIR / "disasters/wildfires/sources/can/fires_enriched.parquet"),
)


def list_wildfire_year_files():
    """Return available yearly wildfire parquet files (year, path), sorted by year."""
    if is_cloud_mode():
        # In S3 mode, generate the currently published year paths.
        # This avoids probing missing future partitions like 2025 when the
        # wildfire package only goes through 2024.
        files = []
        base = GLOBAL_DIR / "disasters/wildfires/by_year_enriched"
        for yr in range(2002, 2025):
            path = base / f"fires_{yr}_enriched.parquet"
            files.append((yr, path))
        return files

    files_by_year = {}
    for base, suffix in [
        (GLOBAL_DIR / "disasters/wildfires/by_year_enriched", "_enriched.parquet"),
        (GLOBAL_DIR / "disasters/wildfires/by_year", ".parquet"),
    ]:
        if not base.exists():
            continue
        for path in base.glob(f"fires_*{suffix}"):
            stem = path.stem
            parts = stem.split("_")
            if len(parts) < 2:
                continue
            try:
                yr = int(parts[1])
                # Prefer the enriched partition when both enriched and raw
                # yearly files exist for the same year.
                if yr not in files_by_year or suffix == "_enriched.parquet":
                    files_by_year[yr] = path
            except Exception:
                continue
    return sorted(files_by_year.items(), key=lambda x: x[0])


def wildfire_year_from_path(path) -> int | None:
    """Extract 4-digit year from wildfire file names."""
    stem = path.stem
    parts = stem.split("_")
    if len(parts) < 2:
        return None
    try:
        return int(parts[2]) if parts[0] == "fire" and parts[1] == "progression" else int(parts[1])
    except Exception:
        return None


def _load_wildfire_event_record(event_id: str, include_perimeter: bool = True):
    """Return the first matching wildfire event row across all event sources.

    The heavy perimeter string is read only when include_perimeter is true.
    """
    normalized_event_id = str(event_id or "").strip()
    if not normalized_event_id:
        return None

    for source_id, summary_path in WILDFIRE_SUMMARY_SOURCES:
        if not parquet_available(summary_path):
            continue
        try:
            df = select_rows(
                summary_path,
                columns=WILDFIRE_EVENT_RECORD_COLUMNS + (("perimeter",) if include_perimeter else ()),
                exact_filters={"event_id": normalized_event_id},
            )
        except Exception:
            continue
        if df is None or df.empty:
            continue
        row = df.iloc[0].to_dict()
        row["source_id"] = source_id
        return row
    return None


def _wildfire_source_supports_progression(source_id: str, row: dict | None = None) -> bool:
    if str(source_id or "").strip() != "global_fire_atlas":
        return False
    if isinstance(row, dict):
        value = row.get("has_progression")
        if value is not None and not pd.isna(value):
            try:
                return bool(value)
            except Exception:
                return False
    return True


def _extract_wildfire_event_year(row: dict | None) -> int | None:
    if not isinstance(row, dict):
        return None
    value = row.get("year")
    if value is not None and not pd.isna(value):
        try:
            return int(value)
        except Exception:
            pass
    timestamp_value = row.get("timestamp")
    if timestamp_value is None or pd.isna(timestamp_value):
        return None
    try:
        ts = pd.to_datetime(timestamp_value, errors="coerce")
    except Exception:
        return None
    if ts is None or pd.isna(ts):
        return None
    return int(ts.year)


def _candidate_wildfire_detail_years(resolved_year: int | None) -> list[int]:
    """Return likely year partitions for detail lookups, including year edges."""
    available_years = {int(year) for year, _path in list_wildfire_year_files()}
    if resolved_year is None:
        return sorted(available_years)

    candidates: list[int] = []
    for candidate_year in (resolved_year - 1, resolved_year, resolved_year + 1):
        if candidate_year in available_years and candidate_year not in candidates:
            candidates.append(candidate_year)
    return candidates


def _split_wildfire_detail_years(resolved_year: int | None) -> tuple[list[int], list[int]]:
    """Return exact-year candidates first, with boundary years as fallback."""
    if resolved_year is None:
        return [], []
    exact_years = _candidate_wildfire_detail_years(resolved_year)
    primary = [year for year in exact_years if year == resolved_year]
    fallback = [year for year in exact_years if year != resolved_year]
    return primary, fallback


def _resolve_wildfire_event_year(event_id: str, year: int | None = None) -> int | None:
    """Resolve a wildfire event's year from summary data before scanning detail files."""
    import pandas as pd

    if year is not None:
        return year

    event_row = _load_wildfire_event_record(event_id, include_perimeter=False)
    resolved_from_event = _extract_wildfire_event_year(event_row)
    if resolved_from_event is not None:
        return resolved_from_event

    summary_candidates = [
        GLOBAL_DIR / "disasters/wildfires/fires.parquet",
        first_available_path(
            GLOBAL_DIR / "disasters/wildfires/sources/usa/fires_enriched.parquet",
            COUNTRIES_DIR / "USA/disasters/wildfires/fires_enriched.parquet",
        ),
        first_available_path(
            GLOBAL_DIR / "disasters/wildfires/sources/can/fires_enriched.parquet",
            COUNTRIES_DIR / "CAN/wildfires/fires_enriched.parquet",
        ),
    ]

    for summary_path in summary_candidates:
        if summary_path is None or not parquet_available(summary_path):
            continue
        try:
            df = select_rows(
                summary_path,
                columns=["event_id", "timestamp"],
                exact_filters={"event_id": event_id},
            )
            if df is None or df.empty:
                continue
            row = df.iloc[0]
            ts = pd.to_datetime(row.get("timestamp"), errors="coerce")
            if pd.notna(ts):
                return int(ts.year)
        except Exception:
            continue

    matched_years: list[int] = []
    for candidate_year, summary_path in list_wildfire_year_files():
        if not parquet_available(summary_path):
            continue
        try:
            df = select_rows(
                summary_path,
                columns=["event_id"],
                exact_filters={"event_id": event_id},
            )
            if df is not None and not df.empty:
                matched_years.append(candidate_year)
        except Exception:
            continue

    if len(matched_years) == 1:
        return matched_years[0]
    return None


def wildfire_frame_file(event_path: Path, event_id: str):
    """Return (is_release, frame_path). A release must never borrow frames from another install."""
    source = Path(event_path).parent
    if source.parent.name != "sources" or source.parent.parent.name != "data":
        return False, None
    match = re.fullmatch(r"gfa:([0-9]{4}):[^:]+", event_id)
    if not match:
        return True, None
    # A December ignition can continue into January. Partition by the
    # source-file key encoded in the event ID, not the requested date.
    directory = source.parent.parent / "packs/wildfires/data/sources/gfa/progression"
    return True, directory / f"frames_{match[1]}.parquet"


def load_wildfire_progression_matches(event_id: str, *, event_path: Path | None = None, resolved_year: int | None = None, include_perimeter: bool = True, limit: int | None = None):
    """Read matching year-partitioned progression frames for map and MCP."""
    if event_path is not None:
        packaged, path = wildfire_frame_file(event_path, event_id)
        if packaged:
            if path is None or not parquet_available(path):
                return []
            columns = ["event_id", "frame_part_id", "day_num", "date", "area_km2",
                       "frame_date_provenance", "frame_geometry_provenance"]
            if include_perimeter:
                columns.append("derived_frame_polygon_geojson")
            frame = select_rows(path, columns=columns, exact_filters={"event_id": event_id},
                                order_by=("date", "day_num", "frame_part_id"), limit=limit)
            if frame.empty:
                return []
            return [(wildfire_year_from_path(path),
                     frame.rename(columns={"derived_frame_polygon_geojson": "perimeter"}))]
    progression_path = GLOBAL_DIR / "disasters/wildfires"
    if resolved_year is None:
        resolved_year = _resolve_wildfire_event_year(event_id)
    primary_years, fallback_years = _split_wildfire_detail_years(resolved_year)
    candidate_groups = []
    if primary_years:
        candidate_groups.append([progression_path / f"fire_progression_{candidate_year}.parquet" for candidate_year in primary_years])
    if fallback_years:
        candidate_groups.append([progression_path / f"fire_progression_{candidate_year}.parquet" for candidate_year in fallback_years])
    if not candidate_groups:
        candidate_groups = [sorted(progression_path.glob("fire_progression_*.parquet"), reverse=True)]
    columns = WILDFIRE_PROGRESSION_COLUMNS if include_perimeter else tuple(name for name in WILDFIRE_PROGRESSION_COLUMNS if name != "perimeter")
    matches = []
    for candidate_files in candidate_groups:
        for prog_file in candidate_files:
            if not is_cloud_mode() and not prog_file.exists():
                continue
            frame = select_rows(
                prog_file, columns=columns, exact_filters={"event_id": str(event_id)},
                order_by="date", limit=limit,
            )
            if not frame.empty:
                matches.append((wildfire_year_from_path(prog_file), frame))
        if matches:
            break
    return matches
