"""Availability shared by public metric discovery and query responses."""
from __future__ import annotations


NHC_2024_SOURCE = "nhc_atlantic_2024_season_summary"
NHC_IMPACT_METRICS = {"nhc_reported_direct_deaths", "nhc_reported_us_damage_usd"}


DFO_V090_LATEST_EVENT_START = "2024-01-06"
DFO_EVENT_IMPACT_SCOPE = "Figures cover the dated DFO event in this row. Nationwide or seasonal assessments can cover a wider period or area."
SPC_DAMAGE_CATEGORY = "spc_historical_property_damage_category"
SPC_DAMAGE_REFERENCE = "https://www.weather.gov/media/pub/pdf/sdata/061997.pdf#page=319"
SPC_DAMAGE_CATEGORY_RANGES = {
    str(code): {"lower_usd": 0 if code == 1 else upper // 10, "upper_usd": upper}
    for code, upper in enumerate((50, 500, 5000, 50000, 500000, 5000000, 50000000, 500000000, 5000000000), 1)
}


def is_dfo_v090(metadata: dict) -> bool:
    return metadata.get("source_id") == "floods" and any(
        isinstance(source, dict) and source.get("source_id") == "dfo_v090"
        for source in metadata.get("upstream_sources") or []
    )


def metric_coverage_record(metric_id: str, metric: dict, metadata: dict) -> dict:
    """Fill the coverage of the already-published NHC summary edition."""
    if (metadata.get("source_id") == "hurricanes" and metric_id in NHC_IMPACT_METRICS
            and any(item.get("source_id") == NHC_2024_SOURCE for item in metadata.get("upstream_sources") or []
                    if isinstance(item, dict))):
        coverage = {"years": [2024], "basins": ["NA"], **metric}
        if coverage["years"] == [2024, 2024]:
            coverage["years"] = [2024]
        return coverage
    if metadata.get("source_id") == "tornadoes" and metric_id == SPC_DAMAGE_CATEGORY:
        return {"category_ranges_usd": SPC_DAMAGE_CATEGORY_RANGES, "category_source_url": SPC_DAMAGE_REFERENCE,
                "category_unknown": "0 or blank means no amount was reported.", **metric}
    return metric
