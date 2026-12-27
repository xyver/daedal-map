"""Shared disaster projections used by routes, event reads, and prewarm."""

# helpers
DISPLAY_LIFECYCLE_FIELDS = (
    "display_start_timestamp",
    "display_end_timestamp",
    "display_animation_kind",
    "display_wave_speed_km_per_ms",
    "display_max_radius_km",
)


# earthquakes
EARTHQUAKE_MAP_COLUMNS = (
    "event_id",
    "source_event_id",
    "source_id",
    "magnitude",
    "depth_km",
    "felt_radius_km",
    "damage_radius_km",
    "place",
    "timestamp",
    "year",
    "loc_id",
    "latitude",
    "longitude",
    "source_lat",
    "source_lon",
    "mainshock_id",
    "sequence_id",
    "is_mainshock",
)

EARTHQUAKE_EVENT_COLUMNS = EARTHQUAKE_MAP_COLUMNS + (
    "display_start_timestamp", "display_end_timestamp",
    "display_animation_kind", "display_wave_speed_km_per_ms", "display_max_radius_km",
)

TSUNAMI_LINK_SUMMARY_COLUMNS = (
    "event_id",
    "loc_id",
    "year",
    "cause",
    "max_water_height_m",
)


# floods
FLOOD_EVENT_COLUMNS = (
    "event_id",
    "year",
    "timestamp",
    "end_timestamp",
    "duration_days",
    "country",
    "area_km2",
    "severity",
    "deaths",
    "displaced",
    "source",
    "has_geometry",
    "latitude",
    "longitude",
    "loc_id",
    "parent_loc_id",
    "sibling_level",
    "iso3",
    "loc_confidence",
) + tuple(DISPLAY_LIFECYCLE_FIELDS)

FLOOD_EVENT_GEOMETRY_COLUMNS = FLOOD_EVENT_COLUMNS + ("perimeter",)


# hurricanes
HURRICANE_MAP_STORM_COLUMNS = (
    "storm_id", "name", "year", "basin", "max_wind_kt", "min_pressure_mb",
    "max_category", "num_positions", "start_date", "end_date", "made_landfall",
    "loc_id", "display_start_timestamp", "display_end_timestamp",
    "display_animation_kind",
)

HURRICANE_TRACK_POSITION_COLUMNS = ("storm_id", "timestamp", "latitude", "longitude")

HURRICANE_STORM_NAME_COLUMNS = ("storm_id", "name")


# landslides
LANDSLIDE_EVENT_COLUMNS = (
    "event_id",
    "year",
    "timestamp",
    "event_name",
    "deaths",
    "injuries",
    "missing",
    "affected",
    "houses_destroyed",
    "damage_usd",
    "source",
    "loc_id",
    "latitude",
    "longitude",
) + tuple(DISPLAY_LIFECYCLE_FIELDS)


# tornadoes
TORNADO_MAP_COLUMNS = (
    "event_id", "tornado_scale", "tornado_length_mi", "tornado_width_yd",
    "felt_radius_km", "damage_radius_km", "timestamp", "time", "year",
    "deaths_direct", "injuries_direct", "damage_property", "location", "loc_id",
    "latitude", "longitude", "end_latitude", "end_longitude", "sequence_id",
    "sequence_position", "sequence_count", "display_start_timestamp",
    "display_end_timestamp", "display_animation_kind",
)

TORNADO_EVENT_COLUMNS = tuple(
    dict.fromkeys(
        TORNADO_MAP_COLUMNS
        + ("deaths_indirect", "injuries_indirect", "damage_crops")
        + tuple(DISPLAY_LIFECYCLE_FIELDS)
    )
)


# tsunamis
TSUNAMI_EVENT_COLUMNS = (
    "event_id",
    "source_event_id",
    "source_id",
    "year",
    "timestamp",
    "country",
    "location",
    "cause",
    "cause_code",
    "eq_magnitude",
    "max_water_height_m",
    "intensity",
    "runup_count",
    "deaths",
    "damage_millions",
    "loc_id",
    "geometry_assignment_kind",
    "geometry_family",
    "geometry_bank",
    "geometry_candidate_count",
    "physical_surface",
    "latitude",
    "longitude",
    "source_lat",
    "source_lon",
) + tuple(DISPLAY_LIFECYCLE_FIELDS)

TSUNAMI_RUNUP_COLUMNS = (
    "runup_id",
    "event_id",
    "year",
    "timestamp",
    "country",
    "location",
    "water_height_m",
    "horizontal_inundation_m",
    "dist_from_source_km",
    "arrival_travel_time_min",
    "deaths",
    "loc_id",
    "latitude",
    "longitude",
)

TSUNAMI_LINK_COLUMNS = ("event_id", "loc_id")

EARTHQUAKE_LINK_SUMMARY_COLUMNS = ("event_id", "loc_id", "year", "magnitude", "place")


# volcanoes
VOLCANO_EVENT_COLUMNS = (
    "event_id",
    "source_event_id",
    "source_id",
    "eruption_id",
    "volcano_name",
    "volcano_number",
    "vei",
    "vei_max",
    "VEI",
    "felt_radius_km",
    "damage_radius_km",
    "activity_type",
    "activity_area",
    "year",
    "end_year",
    "timestamp",
    "end_timestamp",
    "duration_days",
    "is_ongoing",
    "loc_id",
    "latitude",
    "longitude",
    "source_lat",
    "source_lon",
) + tuple(DISPLAY_LIFECYCLE_FIELDS)

VOLCANO_RELATED_EARTHQUAKE_COLUMNS = ("event_id", "volcano_name", "earthquake_event_ids")


# wildfires
WILDFIRE_EVENT_COLUMNS = (
    "event_id",
    "fire_name",
    "timestamp",
    "latitude",
    "longitude",
    "area_km2",
    "burned_acres",
    "duration_days",
    "source",
    "has_progression",
    "loc_id",
    "parent_loc_id",
    "sibling_level",
    "iso3",
    "loc_confidence",
    "display_start_timestamp",
    "display_end_timestamp",
    "display_animation_kind",
    "land_cover",
)

WILDFIRE_EVENT_RECORD_COLUMNS = (
    "event_id",
    "year",
    "timestamp",
    "has_progression",
    "fire_name",
    "source",
    "loc_id",
)

WILDFIRE_PROGRESSION_COLUMNS = ("event_id", "frame_id", "frame_part_id", "day_num", "date", "area_km2", "loc_id", "source", "perimeter")


# nws_historical
NWS_EVENT_COLUMNS = (
    "event_id", "product_id", "event", "headline", "description", "instruction", "area",
    "expires", "certainty", "status", "message_type", "sender_name",
    "urgency", "severity", "is_emergency", "start_time", "end_time",
    "affected_area_names", "source_product_url", "phenomenon_code",
    "affected_loc_ids", "latitude", "longitude",
)

NWS_EVENT_GEOMETRY_COLUMNS = NWS_EVENT_COLUMNS + ("native_geometry_geojson",)

NWS_YEARLY_TEXT_COLUMNS = ("product_id", "headline", "description", "instruction", "area", "fetch_status")


# Cross-hazard event projections and link limits
LINK_COLUMNS = [
    "parent_loc_id",
    "child_loc_id",
    "parent_event_id",
    "child_event_id",
    "link_type",
    "source",
    "confidence",
]


EVENT_SUMMARY_COLUMNS = [
    "reported_fire_name", "reported_area_ha", "reviewed_alias_event_id", "max_wind_source",
    "time_precision", "source_country", "source_location_name", "binding_status", "binding_method",
    "origin_location_basis", "reported_runups", "max_water_height_m", "shakemap_atlas_event_id",
    "reported_deaths", "reported_total_deaths", "reported_injuries", "noaa_reported_max_intensity",
    "source_length_mi", "source_width_yd", "source_scale", "max_scale",
    "source_area_km2", "source_duration_days", "source_fatalities", "source_displaced",
    "source_severity", "source_cause", "source_basis", "source_county_name", "source_county_type",
    "episode_id", "source_area_binding_method", "source_deaths_direct", "source_deaths_indirect",
    "municipality_name", "state_code", "atlas_reported_deaths", "atlas_reported_injuries",
    "vei_max", "volcano_number", "end_year", "ongoing_reported", "ongoing_as_of",
    "start_time_qualified", "end_time_qualified", "native_start_year_uncertainty",
    "noaa_reported_eruption_deaths", "noaa_reported_total_deaths",
    "reported_scope", "measure_scope", "parent_event_id", "measurement_time_precision",
    "ibtracs_event_id", "storm_name", "state", "county_label", "impact_scope",
    "source_geography_label", "source_edition", "nhc_reported_county_direct_deaths",
    "nhc_annual_report_deaths", "nhc_reported_direct_deaths", "nhc_tcr_direct_deaths",
    "nhc_tcr_indirect_deaths", "nhc_tcr_unclassified_deaths", "nhc_tcr_total_deaths",
    "nhc_season_pdf_direct_deaths", "noaa_episode_eruption_deaths", "noaa_episode_total_deaths",
    "reported_direct_injuries", "reported_indirect_injuries", "atlas_reported_displaced",
    "atlas_reported_homeless", "reported_damage_million_usd", "reported_total_damage_million_usd",
    "source_lat", "source_lon", "source_end_lat", "source_end_lon",
    "event_id", "source_event_id", "upstream_event_id", "storm_id", "eruption_id",
    "event_type", "name", "place", "location", "volcano_name", "fire_name",
    "loc_id", "parent_loc_id", "containing_loc_id", "iso3", "country", "region",
    "binding_level", "origin_county_basis", "location_basis", "source_state", "event_anchor_method",
    "timestamp", "start_date", "end_date", "end_timestamp", "year", "last_updated",
    "latitude", "longitude", "end_latitude", "end_longitude",
    "magnitude", "depth_km", "severity", "VEI", "is_ongoing", "status",
    "area_km2", "burned_acres", "duration_days", "max_wind_kt", "min_pressure_mb",
    "max_category", "num_positions", "made_landfall", "has_wind_radii",
    "has_geometry", "has_progression", "runup_count", "aftershock_count",
    "mainshock_id", "sequence_id", "sequence_position", "sequence_count",
    "deaths", "injuries", "displaced", "damage_usd", "damage_millions",
    "source", "source_url", "source_event_url", "data_quality",
    "flow_window_start", "flow_window_end", "postfire_reported_fatalities",
    "postfire_reported_injuries", "postfire_reported_dwellings", "postfire_reported_single_loss_usd",
    "source_earthquake_event_id", "noaa_significant_match_id",
    "generator_earthquake_event_id", "generator_earthquake_match_basis",
    "generator_earthquake_source_url", "generator_earthquake_match_status",
]


EVENT_GEOMETRY_COLUMNS = ["perimeter", "track_coords", "bbox"]


_EVENT_ROW_PASSTHROUGH_COLUMNS = tuple(dict.fromkeys(
    tuple(EVENT_SUMMARY_COLUMNS)
    + EARTHQUAKE_EVENT_COLUMNS
    + TSUNAMI_EVENT_COLUMNS
    + VOLCANO_EVENT_COLUMNS
    + LANDSLIDE_EVENT_COLUMNS
    + TORNADO_EVENT_COLUMNS
    + FLOOD_EVENT_COLUMNS
    + HURRICANE_MAP_STORM_COLUMNS
    + WILDFIRE_EVENT_COLUMNS
    + ("lat", "lon", "centroid_lat", "centroid_lon", "vei")
    + ("observed_at", "event_time", "start_time", "updated_at", "time", "date")
    + tuple(DISPLAY_LIFECYCLE_FIELDS)
))


EXACT_EVENT_ROW_COLUMNS = tuple(dict.fromkeys(_EVENT_ROW_PASSTHROUGH_COLUMNS + tuple(EVENT_GEOMETRY_COLUMNS)))


LINKED_EVENT_ROW_COLUMNS = _EVENT_ROW_PASSTHROUGH_COLUMNS


EVENT_DETAIL_LIMIT = 500


MAX_CHAIN_DEPTH = 2
