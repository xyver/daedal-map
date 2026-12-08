"""Availability shared by public metric discovery and query responses."""
from __future__ import annotations


NHC_2024_SOURCE = "nhc_atlantic_2024_season_summary"
NHC_IMPACT_METRICS = {"nhc_reported_direct_deaths", "nhc_reported_us_damage_usd"}


def metric_coverage_record(metric_id: str, metric: dict, metadata: dict) -> dict:
    """Fill the coverage of the already-published NHC summary edition."""
    if (metadata.get("source_id") == "hurricanes" and metric_id in NHC_IMPACT_METRICS
            and any(item.get("source_id") == NHC_2024_SOURCE for item in metadata.get("upstream_sources") or []
                    if isinstance(item, dict))):
        coverage = {"years": [2024], "basins": ["NA"], **metric}
        if coverage["years"] == [2024, 2024]:
            coverage["years"] = [2024]
        return coverage
    return metric
