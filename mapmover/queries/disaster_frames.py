"""Ordered disaster observations shared by map and MCP projections."""

from __future__ import annotations

from mapmover.api_query_shared import json_safe
from mapmover.paths import GLOBAL_DIR
from mapmover.queries.tables import select_rows
from mapmover.queries.disaster_paths import release_data


HURRICANE_POSITION_COLUMNS = (
    "event_id", "frame_id", "storm_id", "observed_at", "timestamp",
    "latitude", "longitude", "wind_kt", "pressure_mb", "category", "status",
    "r34_ne", "r34_se", "r34_sw", "r34_nw",
    "r50_ne", "r50_se", "r50_sw", "r50_nw",
    "r64_ne", "r64_se", "r64_sw", "r64_nw",
)


def load_hurricane_positions(storm_id: str, *, event_path=None, limit: int | None = None) -> list[dict]:
    """Read chronological positions, including all available wind quadrants."""
    base = release_data(event_path, "hurricanes") if event_path is not None else None
    if base is not None:
        aliases = {"position_id": "frame_id", "source_lat": "latitude", "source_lon": "longitude",
                   "usa_sshs": "category", "usa_status": "status"}
        aliases.update({f"usa_r{speed}_{quad}_nm": f"r{speed}_{quad}"
                        for speed in (34, 50, 64) for quad in ("ne", "se", "sw", "nw")})
        frame = select_rows(
            base / "sources/ibtracs_v04r01/positions.parquet",
            columns=["event_id", "timestamp", "position_order", "wind_kt", "pressure_mb",
                     "wind_source", "pressure_source", "time_precision", "iflag", "track_type", *aliases],
            exact_filters={"event_id": storm_id, "canonical_storm": True},
            order_by=("position_order", "position_id"), limit=limit,
        ).rename(columns=aliases)
        frame["storm_id"] = storm_id
    else:
        frame = select_rows(
            GLOBAL_DIR / "disasters/hurricanes/positions.parquet",
            columns=HURRICANE_POSITION_COLUMNS,
            exact_filters={"storm_id": storm_id},
            order_by="timestamp",
            limit=limit,
        )
    return [
        {str(key): json_safe(value) for key, value in item.items()}
        for item in frame.to_dict(orient="records")
    ]


def ensure_year_column(df):
    """Extract year from timestamp column if needed."""
    import pandas as pd

    if "year" not in df.columns and "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
        df["year"] = df["timestamp"].dt.year
    return df
