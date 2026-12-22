"""Field scope shared by metric discovery, data and event detail."""

# NOAA publishes individual hazard amounts separately from combined losses.
DAMAGE_SCOPES = {
    "earthquakes_events": {
        "noaa_reported_damage_million_usd": (
            "earthquake_damage_only",
            "NOAA earthquake damage (damageMillionsDollars), million USD. "
            "The wider disaster estimate (damageMillionsDollarsTotal) is a separate field "
            "and can include tsunami losses. Linked estimates can overlap. Do not add them.",
        ),
    },
    "tsunamis_events": {
        "reported_damage_million_usd": (
            "tsunami_damage_only",
            "NOAA tsunami damage, million USD. This may overlap the associated earthquake record.",
        ),
        "reported_total_damage_million_usd": (
            "combined_disaster_damage",
            "NOAA total damage, million USD, including associated effects. Do not add linked event estimates.",
        ),
    },
}


def metric_scope(source_id, metric, unit=None):
    if str(source_id).startswith("can_census_98100254_"):
        return ("Statistics Canada 98-10-0254 covers only private households in on-reserve, "
                "non-farm private dwellings (2021 Census, 25% sample). National and provincial "
                "figures describe this population only. Do not use them as general shelter costs.")
    if "LCU" in str(unit or "").upper().split():
        return ("Local currency units differ across economies. For international comparisons, "
                "select a common currency or purchasing-power measure with a consistent price basis.")
    entry = DAMAGE_SCOPES.get(source_id, {}).get(metric)
    return entry[1] if entry else None


def add_metric_scopes(payload, source_id, fields):
    units = payload.get("metric_units") or {}
    notes = {field: note for field in fields if (note := metric_scope(source_id, field, units.get(field)))}
    if notes:
        payload["metric_scope"] = notes
