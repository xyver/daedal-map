from __future__ import annotations

import json
import unittest
from unittest import mock

from mcp_discovery_shared import (
    catalog_download_payload,
    compact_catalog_payload,
    compact_pack_detail,
    data_access_workflow,
    filter_data_catalog_payload,
    full_catalog_payload,
    mcp_full_pack_detail,
    mcp_pack_metric_detail,
    mcp_pack_metric_search,
    mcp_pack_source_detail,
    pack_download_payload,
)
from mapmover.runtime import reference_exchange
from mapmover.runtime.reference_exchange import (
    get_geometry_reference,
    list_reference_systems,
    read_geometry_catalog,
)


class MCPDiscoveryCompactionTests(unittest.TestCase):
    def test_pack_detail_shows_same_version_build_changes(self) -> None:
        payload = {"pack_id": "wdi", "pack_version": "1.2.0",
            "build_id": "newbuild", "previous_build_id": "oldbuild",
            "build_changes": ["Corrected GDP wording and completed metric metadata."]}
        detail = mcp_full_pack_detail(payload, catalog="data")
        self.assertEqual(detail["previous_build_id"], "oldbuild")
        self.assertEqual(detail["build_changes"], payload["build_changes"])

    def test_yearly_pack_ignores_timeless_reference_source(self) -> None:
        payload = {
            "pack_id": "factbook",
            "temporal_coverage": {"start": "1990", "end": "2026"},
            "sources": [
                {"source_id": "population", "temporal_coverage": {"granularity": "yearly"}},
                {"source_id": "country_names", "temporal_coverage": {
                    "kind": "static", "frequency": "static", "field": None}},
            ],
        }
        detail = mcp_full_pack_detail(payload, catalog="data")
        self.assertEqual(detail["temporal_coverage"]["granularity"], "yearly")

    def test_pack_download_url_uses_published_build_key(self) -> None:
        artifact = "https://downloads.daedalmap.com/downloadable/packs/demo/demo-lite/stable/1.2.0/pack.zip?build=abc123"
        payload = {"pack_id": "demo", "download": {"artifact_url": artifact, "sha256": "abc123"}}
        detail = mcp_full_pack_detail(payload, catalog="data")
        self.assertEqual(detail["download_url"], artifact)
        self.assertEqual(detail["download_metadata_url"], "https://app.daedalmap.com/api/v1/packs/demo/download")
        self.assertEqual(pack_download_payload("demo", catalog="data", payload=payload)["media_type"], "application/zip")
    def test_quick_start_moves_direct_field_filters_to_equals(self) -> None:
        payload = {"pack_id": "demo", "quick_start": {"first_query_template": {
            "pack_id": "demo", "metrics": ["metric"],
            "filters": {"time": {"value": 2024}, "naics": "11", "disadvantaged": True}}}}
        result = compact_pack_detail(payload)
        expected = {"time": {"value": 2024},
                    "equals": {"naics": "11", "disadvantaged": True}}
        self.assertEqual(result["next_step"]["arguments"]["filters"], expected)
        self.assertEqual(result["quick_start"]["first_query_template"]["filters"], expected)

    def test_catalog_place_time_intersection_separates_unknown_coverage(self) -> None:
        payload = {
            "view": "lite",
            "packs": [
                {"pack_id": "usa_history", "coverage_contract": {"countries": ["USA"]}, "temporal_start": 2000, "temporal_end": 2024},
                {"pack_id": "canada_history", "coverage_contract": {"countries": ["CAN"]}, "temporal_start": 2000, "temporal_end": 2024},
                {"pack_id": "unknown", "coverage_contract": {}, "temporal_start": None, "temporal_end": None},
            ],
        }
        result = filter_data_catalog_payload(
            payload, loc_id="USA-CA", time_range={"start": 2010, "end": 2012}
        )
        self.assertEqual([row["pack_id"] for row in result["packs"]], ["usa_history"])
        self.assertEqual([row["pack_id"] for row in result["uncertain_packs"]], ["unknown"])
        self.assertEqual(result["excluded_count"], 1)
        self.assertEqual(result["resolved_query"]["country_scope"], "USA")

    def test_place_and_time_must_match_the_same_source_window(self) -> None:
        payload = {
            "packs": [{
                "pack_id": "mixed",
                "coverage_contract": {"countries": ["USA", "CAN"]},
                "temporal_start": 1900,
                "temporal_end": 2024,
                "coverage_windows": [
                    {
                        "source_id": "old_usa",
                        "coverage_contract": {"countries": ["USA"]},
                        "temporal_start": 1900,
                        "temporal_end": 1950,
                    },
                    {
                        "source_id": "new_canada",
                        "coverage_contract": {"countries": ["CAN"]},
                        "temporal_start": 2000,
                        "temporal_end": 2024,
                    },
                ],
            }],
        }
        result = filter_data_catalog_payload(
            payload, loc_id="USA-CA", time_range={"start": 2010, "end": 2012},
        )
        self.assertEqual(result["packs"], [])
        self.assertEqual(result["excluded_count"], 1)

    def test_catalog_keeps_selection_fields_and_links_instead_of_nested_policy(self) -> None:
        source = {
            "catalog_version": "1.0",
            "packs": [{
                "pack_id": "demo",
                "title": "Demo",
                "short_description": "Small description",
                "metric_count": 2,
                "material_policy": {"citation": {"entries": [{"text": "large" * 1000}]}},
                "upstream_sources": [{"notes": "large" * 1000}],
            }],
        }

        result = compact_catalog_payload(source)

        self.assertEqual(result["view"], "lite")
        self.assertEqual(result["packs"][0]["pack_id"], "demo")
        self.assertEqual(result["packs"][0]["next_call"]["tool"], "get_pack")
        self.assertNotIn("material_policy", result["packs"][0])
        self.assertNotIn("upstream_sources", result["packs"][0])
        self.assertLess(len(json.dumps(result)), len(json.dumps(source)) // 5)

    def test_catalog_lite_does_not_repeat_source_coverage_windows(self) -> None:
        source = {
            "packs": [{
                "pack_id": "demo",
                "title": "Demo",
                "coverage_contract": {"countries": ["USA"]},
                "coverage_windows": [{"source_id": f"source-{index}", "countries": ["USA"]} for index in range(100)],
            }],
        }

        result = compact_catalog_payload(source)

        self.assertNotIn("coverage_contract", result["packs"][0])
        self.assertNotIn("coverage_windows", result["packs"][0])
        self.assertLess(len(json.dumps(result)), 2_000)

    def test_filtered_catalog_projects_uncertain_rows_after_matching(self) -> None:
        source = {
            "packs": [
                {"pack_id": "matched", "coverage_contract": {"countries": ["USA"]}},
                {"pack_id": "unknown", "coverage_contract": {}},
            ],
        }

        filtered = filter_data_catalog_payload(source, loc_id="USA-CA")
        result = compact_catalog_payload(filtered)

        self.assertEqual([row["pack_id"] for row in result["packs"]], ["matched"])
        self.assertEqual([row["pack_id"] for row in result["uncertain_packs"]], ["unknown"])
        self.assertNotIn("coverage_contract", result["uncertain_packs"][0])
        self.assertTrue(result["resolved_query"]["filter_applied"])

    def test_pack_lite_retains_routing_and_points_to_full_detail(self) -> None:
        source = {
            "pack_id": "demo",
            "title": "Demo",
            "quick_start": {"first_query_template": {"pack_id": "demo", "metrics": ["population"], "filters": {}}},
            "sources": [{"metadata": "large" * 1000}],
            "material_policy": {"citation": {"text": "large" * 1000}},
        }

        result = compact_pack_detail(source)

        self.assertEqual(result["detail"], "lite")
        self.assertEqual(result["quick_start"], source["quick_start"])
        self.assertEqual(result["full_call"]["arguments"]["detail"], "full")
        self.assertEqual(result["download_call"]["arguments"]["detail"], "download")
        self.assertEqual(result["next_step"]["tool"], "get_data")
        self.assertNotIn("sources", result)
        self.assertNotIn("material_policy", result)

    def test_overview_workflow_has_one_executable_discovery_path(self) -> None:
        workflow = data_access_workflow()

        self.assertEqual(
            [step["tool"] for step in workflow["steps"]],
            ["get_catalog", "get_pack", "get_pack", "get_data"],
        )
        # Every advertised call must pass the live argument validators.
        self.assertEqual(workflow["steps"][0]["arguments"], {"catalog": "data"})
        self.assertEqual(set(workflow["steps"][1]["arguments"]), {"pack_id"})
        self.assertEqual(set(workflow["steps"][2]["arguments"]), {"pack_id", "source_id"})
        self.assertEqual(workflow["help"]["overview"]["arguments"]["topic"], "overview")

    def test_catalog_full_adds_metric_ids_but_not_raw_policy(self) -> None:
        result = full_catalog_payload(
            {"packs": [{"pack_id": "demo", "title": "Demo", "metric_ids": ["population"]}]},
        )

        self.assertEqual(result["detail"], "full")
        self.assertEqual(result["packs"][0]["metrics"], ["population"])
        self.assertEqual(result["next_step"]["tool"], "get_pack")

    def test_pack_full_and_download_are_distinct(self) -> None:
        source = {
            "pack_id": "demo",
            "metrics": {"population": "People"},
            "sources": [{"source_id": "demo_source", "source_name": "Demo source",
                         "metrics": {"population": {"reference": "large" * 10000}}}],
            "material_policy": {"large": "raw-only"},
            "quick_start": {"first_query_template": {"pack_id": "demo", "metrics": ["population"]}},
        }

        full = mcp_full_pack_detail(source, catalog="data")
        download = pack_download_payload("demo", catalog="data", payload=source)

        self.assertEqual(full["detail"], "sources")
        self.assertNotIn("material_policy", full)
        self.assertEqual(full["sources"][0]["metric_count"], 1)
        self.assertEqual(full["sources"][0]["metric_ids"], ["population"])
        self.assertNotIn("metrics_call", full["sources"][0])
        self.assertEqual(full["metric_count"], 1)
        self.assertNotIn("full_call", full)
        self.assertNotIn("reference", str(full))
        self.assertLess(len(json.dumps(full)), 35000)
        self.assertEqual(full["next_step"]["tool"], "get_data")
        self.assertEqual(download["detail"], "download")
        self.assertEqual(download["download_url"], "https://app.daedalmap.com/api/v1/packs/demo/download")
        self.assertNotIn("metrics", download)

    def _narrowing_pack(self):
        pack = {
            "pack_id": "wdi",
            "sources": [
                {"source_id": "wb_economy", "source_name": "Economy", "time_granularity": "yearly",
                 "metrics": {"unemployment_total_pct_labor_force": {"name": "Unemployment, total", "unit": "%",
                                                                   "years": [1991, 2025], "countries": 187}}},
                {"source_id": "wb_social", "source_name": "Social",
                 "metrics": {
                     "unemployment_total_pct_labor_force": {"name": "Unemployment, total", "unit": "%"},
                     "unemployment_national": {"name": "Unemployment (national estimate)", "unit": "%"},
                     "gini_index": {"name": "Gini index", "unit": "index"},
                 }},
            ],
        }
        metadata = {
            "wb_social": {
                "description": "Social, labor, and poverty indicators.",
                "time_field": "timestamp", "filterable_fields": ["loc_id", "year"], "sortable_fields": ["loc_id", "year"],
                "temporal_coverage": {"start": "1960-01-01", "end": "2025-01-01", "granularity": "yearly"},
                "metrics": {
                    "unemployment_national": {"aggregation": "weighted_avg", "wdi_code": "SL.UEM.TOTL.NE.ZS",
                                              "keywords": ["labor", "jobless"], "description": "National estimate.",
                                              "years": [1960, 2025], "countries": 209},
                    "gini_index": {"aggregation": "none", "keywords": ["inequality"]},
                },
            },
        }
        return pack, metadata.get

    def test_pack_sources_view_lists_bounded_metric_ids(self) -> None:
        pack, loader = self._narrowing_pack()
        result = mcp_full_pack_detail(pack, catalog="data", source_metadata=loader)
        self.assertEqual(result["detail"], "sources")
        self.assertEqual([s["source_id"] for s in result["sources"]], ["wb_economy", "wb_social"])
        social = result["sources"][1]
        self.assertEqual(social["description"], "Social, labor, and poverty indicators.")
        self.assertEqual(social["metric_count"], 3)
        self.assertEqual(social["temporal_coverage"]["end"], "2025")
        self.assertEqual(result["metric_count"], 3)  # distinct ids across sources
        self.assertIn("unemployment_national", social["metric_ids"])
        self.assertEqual(social["filterable_fields"], ["loc_id", "year"])
        self.assertNotIn("source_id", result["narrowing"])

    def test_narrowed_source_preserves_pack_metric_count(self) -> None:
        pack, loader = self._narrowing_pack()
        result = mcp_pack_source_detail(pack, source_id="wb_economy", source_metadata=loader)
        self.assertEqual(result["metric_count"], 3)
        self.assertEqual(result["selected_metric_count"], 1)
        self.assertEqual(result["source"]["metric_count"], 1)

    def test_pack_sources_advertise_public_filter_aliases(self) -> None:
        pack = {"pack_id": "global_resources", "sources": [{
            "source_id": "msha_mines", "metrics": {
                "msha_mines_status": {"column": "CURRENT_MINE_STATUS"},
            },
        }]}
        result = mcp_full_pack_detail(pack, catalog="data", source_metadata=lambda _: {
            "filterable_fields": ["CURRENT_MINE_STATUS"],
        })
        self.assertEqual(result["sources"][0]["filterable_fields"],
                         ["CURRENT_MINE_STATUS", "msha_mines_status"])

    def test_pack_source_view_merges_metadata_and_query_contract(self) -> None:
        pack, loader = self._narrowing_pack()
        result = mcp_pack_source_detail(pack, source_id="wb_social", source_metadata=loader)
        self.assertEqual(result["detail"], "source_metrics")
        self.assertEqual(result["metric_count"], 3)
        self.assertEqual(result["selected_metric_count"], 3)
        self.assertIn("value", result["query_contract"]["sortable_fields"])
        self.assertIn("unemployment_national", result["query_contract"]["sortable_fields"])
        self.assertEqual(result["query_contract"]["time_field"], "timestamp")
        lines = {line["metric_id"]: line for line in result["metrics"]}
        national = lines["unemployment_national"]
        self.assertEqual(national["aggregation"], "weighted_avg")
        self.assertEqual(national["source_code"], "SL.UEM.TOTL.NE.ZS")
        self.assertEqual(national["source_code_system"], "wdi_code")
        self.assertEqual(national["years"], [1960, 2025])
        self.assertEqual(national["country_count"], 209)
        self.assertNotIn("description", national)  # compact lines leave definitions to metrics=
        self.assertEqual(lines["unemployment_total_pct_labor_force"]["also_in_sources"], ["wb_economy"])

    def test_distinct_record_metrics_generate_schema_valid_source_calls(self) -> None:
        from mcp_surface_shared import build_tool_definitions

        pack = {"pack_id": "global_resources", "sources": [
            {"source_id": "msha_mines", "catalog_surfaces": ["api", "mcp"],
             "metrics": {"msha_mines_record_count": {"column": "record_count"}}},
            {"source_id": "usgs_mrds", "catalog_surfaces": ["api", "mcp"],
             "metrics": {"usgs_mrds_record_count": {"column": "record_count"}}},
        ]}
        schema = next(tool["inputSchema"] for tool in build_tool_definitions()
                      if tool["name"] == "get_data")
        self.assertNotIn("source_id", schema["properties"])
        for source_id in ("msha_mines", "usgs_mrds"):
            detail = mcp_pack_source_detail(pack, source_id=source_id)
            arguments = detail["next_step"]["arguments"]
            self.assertEqual(detail["next_step"]["tool"], "get_data")
            self.assertEqual(arguments["metrics"], [f"{source_id}_record_count"])
            self.assertTrue(set(arguments) <= set(schema["properties"]))

    def test_pack_source_view_names_valid_sources_on_miss(self) -> None:
        pack, loader = self._narrowing_pack()
        result = mcp_pack_source_detail(pack, source_id="wb_missing", source_metadata=loader)
        self.assertEqual(result["error"]["code"], "source_not_in_pack")
        self.assertEqual(result["error"]["details"]["available_source_ids"], ["wb_economy", "wb_social"])

    def test_pack_metric_detail_returns_every_occurrence_and_unknowns(self) -> None:
        pack, loader = self._narrowing_pack()
        result = mcp_pack_metric_detail(
            pack, metric_ids=["unemployment_total_pct_labor_force", "unemployment_national", "nope"],
            source_metadata=loader,
        )
        self.assertEqual(result["detail"], "metric_detail")
        by_id = {item["metric_id"]: item for item in result["metrics"]}
        self.assertEqual([o["source_id"] for o in by_id["unemployment_total_pct_labor_force"]["occurrences"]],
                         ["wb_economy", "wb_social"])
        national = by_id["unemployment_national"]["occurrences"][0]
        self.assertEqual(national["description"], "National estimate.")
        self.assertEqual(national["source_code"], "SL.UEM.TOTL.NE.ZS")
        self.assertNotIn("wdi_code", national)
        self.assertEqual(result["unknown_metrics"], ["nope"])
        missing = mcp_pack_metric_detail(pack, metric_ids=["nope"], source_metadata=loader)
        self.assertEqual(missing["error"]["code"], "metric_not_in_pack")

    def test_pack_metric_search_matches_all_terms_and_ranks_titles_first(self) -> None:
        pack, loader = self._narrowing_pack()
        result = mcp_pack_metric_search(pack, query="unemployment", source_metadata=loader)
        self.assertEqual(result["detail"], "metric_search")
        self.assertEqual(result["match_count"], 3)
        self.assertFalse(result["truncated"])
        keyword_hit = mcp_pack_metric_search(pack, query="jobless", source_metadata=loader)
        self.assertEqual([m["metric_id"] for m in keyword_hit["metrics"]], ["unemployment_national"])
        both_terms = mcp_pack_metric_search(pack, query="unemployment national", source_metadata=loader)
        self.assertEqual([m["metric_id"] for m in both_terms["metrics"]], ["unemployment_national"])
        none = mcp_pack_metric_search(pack, query="tsunami", source_metadata=loader)
        self.assertEqual(none["match_count"], 0)
        self.assertIn("retry_hint", none)

    def test_pack_metric_search_caps_results(self) -> None:
        metrics = {f"population_{i:03d}": {"name": f"Population {i}"} for i in range(40)}
        pack = {"pack_id": "big", "sources": [{"source_id": "s", "metrics": metrics}]}
        result = mcp_pack_metric_search(pack, query="population")
        self.assertEqual(result["match_count"], 40)
        self.assertTrue(result["truncated"])
        self.assertEqual(len(result["metrics"]), 25)

    def test_pack_next_step_uses_its_published_specialist_tool(self) -> None:
        result = compact_pack_detail({
            "pack_id": "earthquakes",
            "preferred_tool": "get_earthquake_events",
            "quick_start": {"first_query_template": {"metrics": ["magnitude"], "limit": 10}},
        })

        self.assertEqual(result["next_step"]["tool"], "get_data")
        self.assertEqual(result["next_step"]["arguments"]["pack_id"], "earthquakes")
        self.assertNotIn("source_id", result["next_step"]["arguments"])

    def test_current_get_data_metadata_is_normalized_to_the_public_schema(self) -> None:
        result = compact_pack_detail({
            "pack_id": "currency",
            "preferred_tool": "get_data",
            "quick_start": {"first_query_template": {"source_id": "currency", "metrics": ["rate"]}},
        })

        self.assertEqual(result["next_step"], {
            "tool": "get_data",
            "arguments": {
                "pack_id": "currency",
                "metrics": ["rate"],
                "filters": {},
            },
        })

    def test_download_view_is_a_small_railway_handoff(self) -> None:
        data = catalog_download_payload("data")
        geometry = catalog_download_payload("geometry")

        self.assertEqual(data["download_url"], "https://app.daedalmap.com/api/v1/catalog/download")
        self.assertEqual(geometry["download_url"], "https://app.daedalmap.com/api/v1/geometry/catalog/download")
        self.assertNotIn("packs", data)
        self.assertNotIn("geometry_banks", geometry)

    def test_public_full_geometry_view_redirects_to_download(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_exchange.load_geometry_catalog",
            return_value={"schema_version": "1.1", "crosswalks": [{"crosswalk_id": "large"}]},
        ):
            result = read_geometry_catalog(view="full")

        self.assertTrue(result["ok"])
        self.assertEqual(result["view"], "full_redirect")
        self.assertIn("/api/v1/geometry/catalog/download", result["download_url"])
        self.assertNotIn("catalog", result)

    def test_reference_system_lite_view_does_not_materialize_crosswalk_records(self) -> None:
        catalog = {
            "reference_systems": [{
                "system": "postal_area",
                "label": "Postal Area",
                "callable": True,
                "publication_status": "published",
                "country_code": "CAN",
            }],
            "crosswalks": [{
                "crosswalk_id": "can_postal",
                "country_code": "CAN",
                "publication_status": "published",
                "callable": True,
            }],
            "crosswalk_artifacts": [],
            "geometry_families": [],
        }
        with (
            mock.patch.object(reference_exchange, "load_geometry_catalog", return_value=catalog),
            mock.patch.object(reference_exchange, "admitted_external_adapters", return_value=[]),
            mock.patch.object(reference_exchange, "_catalog_crosswalks") as full_crosswalks,
        ):
            result = list_reference_systems()

        full_crosswalks.assert_not_called()
        self.assertEqual(result["detail"], "lite")
        self.assertEqual(result["crosswalk_count"], 1)
        self.assertEqual(result["returned_crosswalk_count"], 0)
        self.assertEqual(result["crosswalks"], [])

    def test_geometry_discovery_uses_docs_family_vocabulary_not_source_system_ids(self) -> None:
        catalog = {
            "geometry_family_definitions": [{
                "family_id": "postal_area",
                "label": "Postal areas",
                "short_label": "Postal",
                "description": "Canonical postal definition.",
            }],
            "country_family_coverage": [{
                "country_code": "USA",
                "label": "United States",
                "publication_status": "published",
                "families": [{
                    "family_id": "postal_area",
                    "label": "Drifted source label",
                    "available": True,
                    "publication_status": "published",
                }],
            }],
            "reference_systems": [{
                "reference_system_id": "usa_overlay_zcta",
                "country_code": "USA",
                "system": "overlay_zcta",
                "family_id": "usa_zcta_source_family",
                "callable": True,
                "publication_status": "published",
            }],
        }
        with mock.patch.object(reference_exchange, "load_geometry_catalog", return_value=catalog):
            result = reference_exchange.geometry_catalog_discovery(detail="lite")

        self.assertEqual(result["family_count"], 1)
        self.assertEqual(result["families"][0]["pack_id"], "postal_area")
        self.assertEqual(result["families"][0]["label"], "Postal areas")
        self.assertEqual(result["families"][0]["short_label"], "Postal")
        self.assertEqual(result["families"][0]["countries"], ["USA"])

    def test_geometry_detail_controls_attached_info_independently_of_polygon(self) -> None:
        with mock.patch.object(
            reference_exchange,
            "get_geometry_references",
            return_value={"results": [{"ok": True, "loc_id": "CAN-BC"}]},
        ) as fetch:
            get_geometry_reference("CAN-BC", include_polygon=False, include_info=True)

        fetch.assert_called_once_with(
            ["CAN-BC"], include_polygon=False, include_info=True,
        )


if __name__ == "__main__":
    unittest.main()
