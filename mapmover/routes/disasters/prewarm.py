"""Startup preload of the disaster map frames.

The frames are served by the disaster routes under the same cache keys, so
they read the routes' own column lists.
"""

from __future__ import annotations

import time
from pathlib import Path

import pandas as pd

from mapmover.duckdb_helpers import (
    cache_get,
    cache_set,
    get_default_preload_year_window,
    hurricane_track_join_columns,
    is_cloud_mode,
    make_preload_cache_key,
    resolve_flood_events_path,
)
from mapmover.queries.events import select_filtered_event_rows
from mapmover.routes.disasters.earthquakes import EARTHQUAKE_MAP_COLUMNS as earthquake_columns
from mapmover.routes.disasters.floods import FLOOD_EVENT_GEOMETRY_COLUMNS as flood_columns
from mapmover.routes.disasters.hurricanes import HURRICANE_MAP_STORM_COLUMNS as hurricane_storm_columns
from mapmover.routes.disasters.hurricanes import HURRICANE_TRACK_POSITION_COLUMNS as hurricane_position_columns
from mapmover.routes.disasters.tornadoes import TORNADO_MAP_COLUMNS as tornado_columns
from mapmover.routes.disasters.tsunamis import TSUNAMI_EVENT_COLUMNS as tsunami_columns
from mapmover.routes.disasters.volcanoes import VOLCANO_EVENT_COLUMNS as volcano_columns
from mapmover.routes.disasters.wildfires import WILDFIRE_EVENT_COLUMNS as wildfire_columns


def prewarm_disaster_sources(global_dir: Path) -> None:
    """Pre-warm the default queries for all disaster sources.

    Call this in a background thread from the app lifespan. It populates both
    the DuckDB http metadata cache and our in-memory DataFrame cache so that
    the first user request does not incur cold R2 latency.

    The rolling ten-year Explore window is pre-warmed with the exact filter
    params that the frontend overlay-controller.js uses (min_magnitude,
    min_area_km2, etc.) so that the first preset load hits the cache.
    """
    if not is_cloud_mode():
        return  # pre-warming only needed for R2 mode

    import logging
    log = logging.getLogger(__name__)
    failures: list[str] = []

    # Prewarm the same relative-year window the Explore preset uses.
    preload_start_year, preload_end_year = get_default_preload_year_window(relative_years=10)
    preload_start = f"{preload_start_year:04d}-01-01 00:00:00"
    preload_end = f"{preload_end_year:04d}-12-31 23:59:59"


    # --- earthquakes (min_magnitude 5.5 from overlay-controller.js) ----------
    eq_path = global_dir / "disasters/earthquakes/events.parquet"
    preload_ck = make_preload_cache_key("earthquakes", min_magnitude=5.5)
    if cache_get(preload_ck) is None:
        try:
            t0 = time.monotonic()
            df = select_filtered_event_rows(
                eq_path,
                columns=earthquake_columns,
                start=preload_start,
                end=preload_end,
                min_value_filters={"magnitude": 5.5},
            )
            if not df.empty:
                cache_set(preload_ck, df, permanent=True)
            log.info("prewarm earthquakes preload-range: %d rows in %.1fs", len(df), time.monotonic() - t0)
        except Exception as exc:
            log.warning("prewarm earthquakes preload-range failed: %s", exc)
            failures.append("earthquakes")

    # --- tsunamis (Explore default is every recorded event) ------------------
    ts_path = global_dir / "disasters/tsunamis/events.parquet"
    # This must use the same empty filter signature as OVERLAY_ENDPOINTS.
    # Water height/runup is an analysis metric, not a map-visibility gate; the
    # linked runup table is still fetched only for a selected event.
    preload_ck = make_preload_cache_key("tsunamis")
    if cache_get(preload_ck) is None:
        try:
            t0 = time.monotonic()
            df = select_filtered_event_rows(
                ts_path,
                columns=tsunami_columns,
                start=preload_start,
                end=preload_end,
            )
            if not df.empty:
                cache_set(preload_ck, df, permanent=True)
            log.info("prewarm tsunamis preload-range: %d rows in %.1fs", len(df), time.monotonic() - t0)
        except Exception as exc:
            log.warning("prewarm tsunamis preload-range failed: %s", exc)
            failures.append("tsunamis")

    # --- floods (default preset is severity 2+, data currently ends in 2019) --
    fl_path = resolve_flood_events_path(global_dir)
    flood_preload_end_year = min(preload_end_year, 2019)
    if preload_start_year <= flood_preload_end_year:
        preload_ck = make_preload_cache_key("floods", min_severity=2, include_geometry=True)
        if cache_get(preload_ck) is None:
            try:
                t0 = time.monotonic()
                flood_preload_start = f"{preload_start_year:04d}-01-01 00:00:00"
                flood_preload_end = f"{flood_preload_end_year:04d}-12-31 23:59:59"
                df = select_filtered_event_rows(
                    fl_path,
                    columns=flood_columns,
                    start=flood_preload_start,
                    end=flood_preload_end,
                    min_value_filters={"severity": 2},
                )
                if not df.empty:
                    cache_set(preload_ck, df, permanent=True)
                log.info("prewarm floods preload-range: %d rows in %.1fs", len(df), time.monotonic() - t0)
            except Exception as exc:
                log.warning("prewarm floods preload-range failed: %s", exc)
                failures.append("floods")

    # --- volcanoes/eruptions (default preset is VEI 3+, exclude ongoing) -----
    vol_path = global_dir / "disasters/volcanoes/events.parquet"
    preload_ck = make_preload_cache_key("volcanoes", min_vei=3, exclude_ongoing=True)
    if cache_get(preload_ck) is None:
        try:
            t0 = time.monotonic()
            df = select_filtered_event_rows(
                vol_path,
                columns=volcano_columns,
                start=preload_start,
                end=preload_end,
                min_value_filters={"VEI": 3},
            )
            if not df.empty and "is_ongoing" in df.columns:
                df = df[df["is_ongoing"] != True]
            if not df.empty:
                cache_set(preload_ck, df, permanent=True)
            log.info("prewarm volcanoes preload-range: %d rows in %.1fs", len(df), time.monotonic() - t0)
        except Exception as exc:
            log.warning("prewarm volcanoes preload-range failed: %s", exc)
            failures.append("volcanoes")

    # --- tornadoes (default preset is EF2+, post-fetch scale filter) ----------
    tor_path = global_dir / "disasters/tornadoes/events.parquet"
    preload_ck = make_preload_cache_key("tornadoes", min_scale="EF2")
    if cache_get(preload_ck) is None:
        try:
            t0 = time.monotonic()
            df = select_filtered_event_rows(
                tor_path,
                columns=tornado_columns,
                start=preload_start,
                end=preload_end,
            )
            if not df.empty:
                cache_set(preload_ck, df, permanent=True)
            log.info("prewarm tornadoes preload-range: %d rows in %.1fs", len(df), time.monotonic() - t0)
        except Exception as exc:
            log.warning("prewarm tornadoes preload-range failed: %s", exc)
            failures.append("tornadoes")

    # --- hurricanes (storms.parquet + positions.parquet; route assembles join)
    # Warm DuckDB metadata cache for both files; route handler caches the join.
    hur_storms_path = global_dir / "disasters/hurricanes/storms.parquet"
    hur_positions_path = global_dir / "disasters/hurricanes/positions.parquet"
    preload_ck = make_preload_cache_key("hurricanes_tracks", min_category="Cat1")
    if cache_get(preload_ck) is None:
        try:
            t0 = time.monotonic()
            # storms.parquet has no `timestamp` column - it has `start_date` /
            # `end_date` for each storm - so passing start/end here silently
            # falls through and returns ALL storms (1842-2026, 13.5k rows).
            # Filter by `year` directly so the join only covers storms in the
            # canonical rolling ten-year preload window. Without this, the cached
            # joined frame was ~303k rows instead of ~14k, and every hurricane
            # request paid pandas-on-300k cost.
            storms_df = select_filtered_event_rows(
                hur_storms_path,
                columns=hurricane_storm_columns,
            )
            if not storms_df.empty and "year" in storms_df.columns:
                storms_df = storms_df[
                    (storms_df["year"] >= preload_start_year) & (storms_df["year"] <= preload_end_year)
                ]
            if not storms_df.empty:
                cat_order = {"TD": 0, "TS": 1, "Cat1": 2, "Cat2": 3, "Cat3": 4, "Cat4": 5, "Cat5": 6}
                storms_df = storms_df[storms_df["max_category"].map(lambda x: cat_order.get(x, 0) >= 2)]
                if not storms_df.empty:
                    storm_ids = storms_df["storm_id"].tolist()
                    pos_df = select_filtered_event_rows(
                        hur_positions_path,
                        columns=hurricane_position_columns,
                        in_filters={"storm_id": storm_ids},
                    )
                    pos_df = pos_df.dropna(subset=["latitude", "longitude"])
                    if not pos_df.empty:
                        joined = pos_df.merge(
                            storms_df[list(hurricane_track_join_columns(storms_df.columns))],
                            on="storm_id",
                            how="inner",
                        )
                        if not joined.empty:
                            cache_set(preload_ck, joined, permanent=True)
            log.info("prewarm hurricanes preload-range: %d joined rows in %.1fs", len(joined) if 'joined' in locals() else 0, time.monotonic() - t0)
        except Exception as exc:
            log.warning("prewarm hurricanes preload-range failed: %s", exc)
            failures.append("hurricanes")

    # --- wildfires (the same global + USA + CAN union as the route) ---------
    # This broader union runs last, after the smaller startup tasks and six
    # other disaster slices, so the first visitor does not own its cold read.
    preload_ck = make_preload_cache_key("wildfires", min_area_km2=500, include_perimeter=False)
    if cache_get(preload_ck) is None:
        try:
            t0 = time.monotonic()
            from .paths import COUNTRIES_DIR

            wildfire_frames: list[pd.DataFrame] = []
            # The browser's default request has no location filter, so it
            # deliberately combines the regional source files with the compact
            # canonical global events index. The enriched year partitions are
            # detail assets and must stay out of overview/prewarm scans.
            regional_sources = (
                ("NIFC", global_dir / "disasters/wildfires/sources/usa/fires_enriched.parquet", COUNTRIES_DIR / "USA/disasters/wildfires/fires_enriched.parquet"),
                ("CNFDB", global_dir / "disasters/wildfires/sources/can/fires_enriched.parquet", COUNTRIES_DIR / "CAN/wildfires/fires_enriched.parquet"),
            )
            for source_name, preferred_path, fallback_path in regional_sources:
                source_path = preferred_path if is_cloud_mode() or preferred_path.exists() else fallback_path
                try:
                    # Push the rolling-window predicate into DuckDB. These
                    # regional files are large; loading the complete object
                    # and slicing timestamps in pandas kept startup disaster
                    # prewarm running indefinitely in hosted mode.
                    regional_df = select_filtered_event_rows(
                        source_path,
                        columns=wildfire_columns,
                        start=preload_start,
                        end=preload_end,
                        min_value_filters={"area_km2": 500},
                    )
                    if regional_df.empty:
                        continue
                    regional_df["timestamp"] = pd.to_datetime(regional_df["timestamp"], errors="coerce")
                    if "area_km2" in regional_df.columns:
                        regional_df = regional_df[regional_df["area_km2"] >= 500]
                    elif "burned_acres" in regional_df.columns:
                        regional_df["area_km2"] = regional_df["burned_acres"] * 0.00404686
                        regional_df = regional_df[regional_df["area_km2"] >= 500]
                    if not regional_df.empty:
                        if "source" not in regional_df.columns:
                            regional_df["source"] = source_name
                        wildfire_frames.append(regional_df)
                except Exception as exc:
                    log.warning("prewarm wildfires %s source failed: %s", source_name, exc)
                    failures.append(f"wildfires:{source_name}")

            global_df = select_filtered_event_rows(
                global_dir / "disasters/wildfires/events.parquet",
                columns=wildfire_columns,
                start=preload_start,
                end=preload_end,
                min_value_filters={"area_km2": 500},
            )
            if not global_df.empty:
                global_df["timestamp"] = pd.to_datetime(global_df["timestamp"], errors="coerce")
                if "land_cover" not in global_df.columns:
                    global_df["land_cover"] = ""
                if "source" not in global_df.columns:
                    global_df["source"] = "global_fire_atlas"
                if "iso3" in global_df.columns:
                    global_df = global_df[~global_df["iso3"].isin(["USA", "CAN"])]
                if not global_df.empty:
                    wildfire_frames.append(global_df)

            df = pd.concat(wildfire_frames, ignore_index=True) if wildfire_frames else pd.DataFrame()
            if not df.empty:
                cache_set(preload_ck, df, permanent=True)
            log.info("prewarm wildfires preload-range: %d rows in %.1fs", len(df), time.monotonic() - t0)
        except Exception as exc:
            log.warning("prewarm wildfires preload-range failed: %s", exc)
            failures.append("wildfires")

    if failures:
        raise RuntimeError("Disaster prewarm failed for: " + ", ".join(failures))
    log.info("Pre-warmer complete")
