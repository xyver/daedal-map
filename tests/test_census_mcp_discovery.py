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


def test_canada_census_search_uses_metric_subcategory_terms_and_keeps_query_details():
    source_id = "can_census_98100237_a3"
    pack = {"pack_id": "can_census", "sources": [{"source_id": source_id}]}
    metadata = {
        "layer_discovery": True,
        "subcategory": "Housing",
        "subcategories": ["Housing suitability", "Housing tenure"],
        "metrics": {
            "households_over_one_person_per_room": {
                "name": "Households over one person per room", "subcategory": "Housing suitability",
                "keywords": ["Housing suitability", "overcrowding"], "years": [2021, 2021],
            },
            "renter_households": {
                "name": "Renter households", "subcategory": "Housing tenure",
                "keywords": ["Housing tenure"],
            },
        },
    }
    loader = {source_id: metadata}.get

    result = mcp_pack_metric_search(pack, query="overcrowding", source_metadata=loader)
    assert result["match_count"] == 1
    match = result["metrics"][0]
    assert match["source_id"] == source_id
    assert match["metric_id"] == "households_over_one_person_per_room"
    assert match["subcategory"] == "Housing suitability"
    assert match["years"] == [2021, 2021]
    assert result["next_step"] == {
        "tool": "get_pack", "arguments": {
            "pack_id": "can_census", "metrics": ["households_over_one_person_per_room"],
        },
    }
    detail = mcp_pack_source_detail(pack, source_id=source_id, source_metadata=loader)
    assert detail["source"]["subcategories"] == ["Housing suitability", "Housing tenure"]


def test_canada_census_default_roster_preserves_topics_and_caps_layers():
    sources = [
        {"source_id": f"can_census_{i}", "layer_discovery": True, "subcategory": "Housing", "subcategories": ["Housing tenure"]}
        for i in range(25)
    ]
    sources.append({
        "source_id": "can_census_education", "layer_discovery": True, "subcategory": "Education",
        "subcategories": ["Educational attainment"],
    })
    pack = {"pack_id": "can_census", "sources": sources}
    full = mcp_full_pack_detail(pack, catalog="data")
    overview = pack_roster_view(full)

    assert overview["source_count"] == 26
    assert overview["sources_truncated"] is True
    assert len(overview["sources"]) == 16
    assert {item["subcategory"] for item in overview["sources"]} == {"Education", "Housing"}
    assert overview["layer_topics"][0] == {
        "topic": "Education", "search": "Education", "layer_count": 1,
        "subcategory_count": 1, "subcategories": ["Educational attainment"],
    }
    assert len(pack_roster_view(full, "full")["sources"]) == 26
    search = mcp_pack_metric_search(pack, query="housing tenure")
    assert search["matching_layers"] == [f"can_census_{i}" for i in range(25)]


def test_cbp_sector_search_returns_a_filter_not_a_metric():
    pack = {"pack_id": "usa_cbp", "sources": [{"source_id": "cbp", "metrics": {"emp": {"name": "Employment"}}}]}
    for term in ("accommodation", "food services", "72----"):
        result = mcp_pack_metric_search(pack, query=term)
        assert result["filter_matches"] == [dict(source_id="cbp", field="naics", value="72----",
                                                  name="Accommodation and food services")]
        assert result["match_count"] == 0 and "retry_hint" not in result
        assert result["next_step"]["arguments"]["source_id"] == "cbp"
    assert "filter_matches" not in mcp_pack_metric_search(pack, query="nonexistent")


def test_wildfire_starter_and_climate_range_guidance():
    pack = {"pack_id": "wildfires", "sources": [
        {"source_id": "usgs_postfire_impacts", "metrics": {"event_count": {}}},
        {"source_id": "wildfire_reviewed_annual", "metrics": {"wildfire_reviewed_annual_count": {}}}]}
    result = mcp_full_pack_detail(pack, catalog="data")
    args = result["quick_start"]["first_query_template"]
    assert args == result["next_step"]["arguments"]
    assert args["source_id"] == "wildfire_reviewed_annual"
    archive = mcp_full_pack_detail({"pack_id": "era5_climate_archive",
                                    "quick_start": {"start_here": ["Choose one month."]}}, catalog="data")
    assert "filters.time.start" in archive["quick_start"]["start_here"][0]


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


def test_summary_distinguishes_years_and_census_2000_alias():
    acs = census_source("acs1_county_summary", "Population, housing and income | ACS 1-year 2005\u20132025",
                        2, [2005, 2006, 2021, 2025],
                        {"population": {"name": "Population", "years": [2006, 2025]},
                         "median_household_income": {"name": "Income", "years": [2021, 2025]}})
    sf = census_source("2000_sf1_county", "Population and housing", 2, [2000],
                       {"value": {"name": "Total population", "years": [2000, 2000]}})
    pack = {"pack_id": "usa_census", "sources": [acs, sf]}
    detail = mcp_pack_source_detail(pack, source_id=acs["source_id"])["source"]
    assert "2005" not in detail["source_name"] and "vary" in detail["source_name"]
    assert detail["first_year_by_metric"] == {"population": 2006, "median_household_income": 2021}
    assert "standard 2020 ACS 1-year" in detail["coverage_note"]
    detail = mcp_pack_source_detail(pack, source_id=sf["source_id"])
    assert detail["source"]["metric_aliases"] == {"population": "value"}
    assert detail["metrics"][0]["measure_type"] == "count"


def test_statcan_search_is_compact_and_shows_level_and_population():
    source = "can_census_98100254_detail_a1"
    pack = dict(pack_id="can_census", description="long"*500, source_ids=[source],
                sources=[dict(source_id=source,metrics={"median_shelter_cost": {"name":"Median shelter cost"}})])
    result = mcp_pack_metric_search(pack,query="shelter cost")
    assert "description" not in result and "source_ids" not in result
    metric, = result["metrics"]
    assert metric["geographic_level"] == "admin_1" and "on-reserve" in metric["scope_note"]
    fields = {f"age_65_{n}": {"name": "Age 65"} for n in range(30)}
    fields["july_population_estimate_age_65_plus"] = {"name":"Population aged 65 years and over"}
    pack["sources"] = [dict(source_id="can_census_17100005_detail_a1", metrics=fields)]
    assert mcp_pack_metric_search(pack,query="65+")["metrics"][0]["metric_id"] == "july_population_estimate_age_65_plus"
    detail = mcp_pack_source_detail(pack,source_id=pack["sources"][0]["source_id"])
    assert len(detail["metrics"]) == 31 and "metric_ids_note" in detail["source"]


def test_statcan_search_exposes_disjoint_source_periods():
    source = "can_census_17100015_detail_a1"
    metric = {"name": "Annual migration", "years": [1972, 2026]}
    pack = dict(pack_id="can_census", sources=[
        dict(source_id=source, metrics={"annual_migration": metric})])
    result = mcp_pack_metric_search(pack, query="migration", source_metadata=lambda sid: {
        "available_years": [*range(1972, 2002), 2026]})
    assert result["metrics"][0]["source_periods"] == [[1972, 2001], [2026, 2026]]
    assert "2002-2025" in result["series_hint"]


def test_statcan_search_word_boundaries_and_dated_examples():
    sid = "can_census_98100015_a0"
    pack = dict(pack_id="can_census", sources=[dict(source_id=sid, metrics={
        "population": {"name": "Population", "years": [2021, 2021]},
        "one_parent": {"name": "One-parent families"},
        "renter_households": {"name": "Renter households", "years": [2016, 2021]},
        "median_income": {"name": "Median total income", "keywords": ["population"]}})])
    rent, = mcp_pack_metric_search(pack, query="rent")["metrics"]
    assert rent["metric_id"] == "renter_households"
    assert rent["observation_years"] == [2016, 2021]
    assert mcp_pack_metric_search(pack, query="population total")["metrics"][0]["metric_id"] == "population"
    from contracts.mcp_discovery import mcp_full_pack_detail
    args = mcp_full_pack_detail(pack, catalog="data")["next_step"]["arguments"]
    assert args["source_id"] == sid and args["filters"]["time"]["value"] == 2021


def test_total_population_finds_acs_population():
    source = census_source("acs5_county_summary", "ACS 5-year", 2, [2024], {"population": {"name": "Population"}})
    result = mcp_pack_metric_search({"pack_id": "usa_census", "sources": [source]}, query="total population")
    assert result["metrics"][0]["metric_id"] == "population"


def test_generic_metric_preview_and_acs_cap_discovery():
    fields = {f"measure_{i}": {"name": str(i)} for i in range(24)}
    result = mcp_full_pack_detail({"pack_id": "survey", "sources": [
        {"source_id": "local", "metrics": fields}]}, catalog="data")
    assert "20" in result["metric_preview"]
    assert result["sources"][0]["metrics_call"]["arguments"]["source_id"] == "local"
    source = census_source("acs5_tract_summary", "Tracts", 3, [2024], {"median_home_value": {"name": "Median home value"}})
    pack = {"pack_id": "usa_census", "sources": [source]}
    exact = mcp_pack_metric_detail(pack, metric_ids=["median_home_value"])
    assert exact["metrics"][0]["occurrences"][0]["top_code"]["lower_bound_inclusive"] == 2000000
