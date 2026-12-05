"""Ordered disaster observations shared by map and MCP projections."""

from __future__ import annotations

from mapmover.api_query_shared import json_safe
from mapmover.paths import GLOBAL_DIR
from mapmover.queries.tables import select_rows


HURRICANE_POSITION_COLUMNS = (
    "event_id", "frame_id", "storm_id", "observed_at", "timestamp",
    "latitude", "longitude", "wind_kt", "pressure_mb", "category", "status",
    "r34_ne", "r34_se", "r34_sw", "r34_nw",
    "r50_ne", "r50_se", "r50_sw", "r50_nw",
    "r64_ne", "r64_se", "r64_sw", "r64_nw",
)


def load_hurricane_positions(storm_id: str, *, limit: int | None = None) -> list[dict]:
    """Read chronological positions, including all available wind quadrants."""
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
