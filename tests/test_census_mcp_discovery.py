from contracts.mcp_discovery import (
    mcp_full_pack_detail,
    mcp_pack_metric_detail,
    mcp_pack_metric_search,
    mcp_pack_source_detail,
    pack_roster_view,
)


def census_source(suffix, name, level, years, metrics):
    return {
        "source_id": f"usa_census_{suffix}",
        "source_name": name,
        "catalog_surfaces": ["mcp"],
        "geographic_levels": [level],
        "available_years": years,
        "filterable_fields": ["loc_id", "year", "geometry_source_year"],
        "metrics": metrics,
    }


def test_census_discovery_uses_selected_sources_and_native_boundary_field():
    source = census_source(
        "acs5_tract_summary", "Population, housing and income | Census tracts | ACS 5-year",
        3, [2021, 2022, 2023, 2024],
        {"population": {"name": "Population", "source_code": "B01003_001E", "years": [2021, 2024]}},
    )
    pack = {"pack_id": "usa_census", "sources": [source]}

    full = mcp_full_pack_detail(pack, catalog="data")
    summary = pack_roster_view(full, "summary")
    subject = next(item for item in summary["census_discovery"]["subjects"] if item["subject"] == "Population")
    assert subject["recommended"] == {
        "source_id": source["source_id"], "metric_id": "population",
    }
    assert summary["sources"][0]["geographies"] == ["Census tracts"]
    assert set(summary["census_discovery"]["products"]) == {"acs5"}
    detail = mcp_pack_source_detail(pack, source_id=source["source_id"])
    assert detail["source"]["boundary_edition_field"] == "geometry_source_year"
    assert detail["source"]["period_years"] == 5
    assert detail["metrics"][0]["table_id"] == "B01003"


def test_bachelor_synonym_keeps_exact_metric_year_and_geography():
    metric_id = "B15003_E020_value_2025"
    source = census_source(
        "acs1_county_b15003", "Educational attainment | Counties and equivalents | ACS 1-year",
        2, [2021, 2022, 2023, 2024, 2025],
        {metric_id: {"name": "Bachelor's degree", "description": "Bachelor's degree.",
                     "source_code": "B15003_E020", "years": [2025, 2025]}},
    )
    pack = {"pack_id": "usa_census", "sources": [source]}
    match = mcp_pack_metric_search(pack, query="2025 ACS one-year county education bachelors")["metrics"][0]
    assert match["metric_id"] == metric_id
    assert match["available_years"] == [2025]
    assert match["source_available_years"] == [2021, 2022, 2023, 2024, 2025]
    assert match["description"] == "Bachelor's degree."
    assert mcp_pack_metric_search(pack, query="2024 county bachelor")["match_count"] == 0
    assert mcp_pack_metric_search(pack, query="2025 tract bachelor")["match_count"] == 0


def test_sparse_historical_editions_and_margin_of_error():
    source = census_source(
        "acs5_tract_historical", "Total population | Census tracts | ACS 5-year 2010, 2020",
        3, [2010, 2020],
        {"margin_of_error": {"name": "Total population margin of error", "years": [2010, 2020]},
         "value": {"name": "Total population", "years": [2010, 2020]}},
    )
    pack = {"pack_id": "usa_census", "sources": [source]}
    estimate = mcp_pack_metric_search(pack, query="population")["metrics"][0]
    assert estimate["measure_type"] == "estimate"
    assert estimate["available_years"] == [2010, 2020]
    match = mcp_pack_metric_search(pack, query="population margin of error")["metrics"]
    assert [row["metric_id"] for row in match] == ["margin_of_error"]
    occurrence = mcp_pack_metric_detail(pack, metric_ids=["margin_of_error"])["metrics"][0]["occurrences"][0]
    assert occurrence["measure_type"] == "margin_of_error"
    assert occurrence["confidence_level"] == 0.90
    assert occurrence["available_years"] == [2010, 2020]
    assert mcp_pack_metric_search(pack, query="2015 tract population")["match_count"] == 0
