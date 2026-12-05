import unittest
from types import SimpleNamespace
from unittest.mock import patch

from mapmover.runtime.order_taker_prompt import build_system_prompt_body
from mapmover.order_taker import _bounded_chat_history, _conversation_anchor, _ground_followup_order, _expand_explicit_metric_subset
from mapmover.llm_tools import MAX_TOOL_CONTEXT_CHARS, execute_tool, format_tool_result_for_llm
from mapmover.runtime.postprocess_pipeline import apply_default_time_windows
from mapmover.explore.preprocessor_runtime import detect_location_candidates, extract_country_from_query
from mapmover.explore.chat_lane_runtime import maybe_build_pack_discovery_payload
from mapmover.explore.chat_request_runtime import prepare_explore_request
from mapmover.explore.explore_request_context import extract_chat_request_context


class OrderTakerPromptRuntimeTests(unittest.TestCase):
    def test_named_pack_discovery_uses_active_metadata_without_model(self):
        calls = []
        def tool(name, params):
            calls.append(name)
            if name == "list_packs":
                return {"success": True, "data": {"packs": [{"pack_id": "example_pack", "pack_name": "Example Pack"}]}}
            return {"success": True, "data": {"pack_id": "example_pack", "pack_name": "Example Pack",
                "description": "Published example data.", "temporal_coverage": {"start": "2000-01-01", "end": "2025-01-01"},
                "sources": [{"source_id": "example_source", "source_name": "Example Indicators", "metric_count": 4,
                             "default_question": "Map the example indicator in 2020"}]}}
        response = lambda message, **extra: {"type": "chat", "message": message, **extra}
        with patch("mapmover.explore.chat_lane_runtime.execute_tool", side_effect=tool):
            result = maybe_build_pack_discovery_payload("What can I explore in the Example Pack?", response)
            action = maybe_build_pack_discovery_payload("Show Example Pack on the map", response)
        self.assertEqual(calls, ["list_packs", "get_pack_details"])
        self.assertIn("Published example data.", result["message"])
        self.assertIn("Map the example indicator in 2020", result["message"])
        self.assertIn("[View the full pack page]", result["message"])
        self.assertIn("/packs/example_pack)", result["message"])
        self.assertEqual(result["pack_id"], "example_pack")
        self.assertIsNone(action)

    def test_named_pack_discovery_skips_geographic_preprocessor(self):
        response = {"type": "chat", "message": "Published pack details"}
        route_context = SimpleNamespace(catalog_surface="published")
        orchestrator = SimpleNamespace(preprocess=lambda **_kwargs: self.fail("geographic preprocess ran"))
        with patch("mapmover.explore.chat_request_runtime.maybe_build_pack_discovery_payload", return_value=response):
            prepared = prepare_explore_request(
                body={"query": "What can I explore in Example Pack?"}, route_context=route_context,
                explore_orchestrator=orchestrator,
                extract_chat_request_context_func=extract_chat_request_context,
                maybe_build_shortcut_payload_func=None, address_prompt_response_func=None,
                build_show_borders_response_func=None, build_drilldown_response_func=None,
                fetch_geometries_by_loc_ids_func=None, apply_selected_popup_override_func=None,
                build_chat_response_func=lambda *_args, **_kwargs: None,
            )
        self.assertEqual(prepared["shortcut_payload"], response)

    def test_followup_preserves_explicit_source_and_region_and_rejects_source_switch(self):
        history = [
            {"role": "user", "content": "what data do you have for south america?"},
            {"role": "assistant", "content": "Several global sources cover it."},
            {"role": "user", "content": "show me the world bank education data"},
        ]
        anchor = _conversation_anchor("the metrics of adult education, across all time", history, {})
        self.assertEqual(anchor["source"]["source_id"], "wb_education")
        self.assertEqual(anchor["region"], "south america")
        wrong = _ground_followup_order({"type": "order", "order": {"items": [{"source_id": "04", "metric": "ind_4_2_2"}]}}, anchor)
        self.assertEqual(wrong["type"], "clarify")
        right = _ground_followup_order({"type": "order", "order": {"items": [{"source_id": "wb_education", "metric": "literacy_rate_adult_total"}]}}, anchor)
        self.assertEqual(right["order"]["items"][0]["region"], "south america")
        explicit = _conversation_anchor("Show World Bank education for South America", [], {})
        self.assertEqual(explicit["source"]["source_id"], "wb_education")
        self.assertEqual(explicit["region"], "south america")
        grounded = _ground_followup_order({"type": "order", "order": {"items": [{"source_id": "wb_education", "metric": "literacy_rate_adult_total"}]}}, explicit)
        self.assertEqual(grounded["order"]["items"][0]["region"], "south america")

    def test_all_time_uses_source_coverage_and_broad_region_skips_place_scan(self):
        item = {"source_id": "wb_education", "metric": "literacy_rate_adult_total", "_hints": {"original_query": "adult education across all time"}}
        apply_default_time_windows([item], lambda _: {"temporal_coverage": {"start": "1970-01-01", "end": "2025-01-01"}})
        self.assertEqual((item["year_start"], item["year_end"]), (1970, 2025))
        all_years = {"source_id": "wb_education", "metric": "literacy_rate_adult_total", "_hints": {"original_query": "across all available years"}}
        apply_default_time_windows([all_years], lambda _: {"temporal_coverage": {"start": "1970-01-01", "end": "2025-01-01"}})
        self.assertEqual((all_years["year_start"], all_years["year_end"]), (1970, 2025))
        across_time = {"source_id": "14", "metric": "*", "_hints": {"original_query": "all metrics for 14 across time"}}
        apply_default_time_windows([across_time], lambda _: {"temporal_coverage": {"start": "1996-01-01", "end": "2025-01-01"}})
        self.assertEqual((across_time["year_start"], across_time["year_end"]), (1996, 2025))
        self.assertNotIn("_defaulted_time_range", across_time)
        with (
            patch("mapmover.explore.preprocessor_runtime.detect_location_candidates_impl", side_effect=AssertionError("place scan")),
            patch("mapmover.explore.preprocessor_runtime.extract_country_from_query_impl", side_effect=AssertionError("country scan")),
        ):
            self.assertIsNone(detect_location_candidates("what data do you have for south america?")["best"])
            self.assertIsNone(extract_country_from_query("what data do you have for south america?")["match"])

    def test_explicit_all_named_metric_topics_expand_with_source_metadata(self):
        result = {"type": "order", "order": {"items": [{"source_id": "education", "metric": "adult_literacy", "region": "south america"}]}}
        metadata = {"source_name": "Education", "metrics": {
            "adult_literacy": {"name": "Adult literacy rate"},
            "youth_literacy": {"name": "Youth literacy rate"},
            "primary_attainment": {"name": "Educational attainment, primary, population 25+"},
            "secondary_attainment": {"name": "Educational attainment, secondary, population 25+"},
        }}
        with patch("mapmover.order_taker.load_source_metadata", return_value=metadata):
            expanded = _expand_explicit_metric_subset(result, "Show all adult literacy and educational attainment metrics")
        self.assertEqual([item["metric"] for item in expanded["order"]["items"]], [
            "adult_literacy", "primary_attainment", "secondary_attainment",
        ])
        self.assertTrue(all(item["region"] == "south america" for item in expanded["order"]["items"]))

    def test_mapping_prompt_bounds_catalog_index_without_changing_catalog(self):
        catalog = {"sources": [
            {"source_id": f"source_{index:03d}", "source_name": f"Source {index}",
             "pack_id": "example", "scope": "global"}
            for index in range(200)
        ]}
        with patch("mapmover.runtime.order_taker_prompt.load_usa_admin", return_value={"state_abbreviations": {}}):
            prompt = build_system_prompt_body(catalog, {"regional_groupings": {}})
        self.assertIn("source_000", prompt)
        self.assertNotIn("source_199", prompt)
        self.assertIn("120 more sources: use list_packs and get_pack_details", prompt)
        self.assertEqual(len(catalog["sources"]), 200)

    def test_app_discovery_keeps_only_active_pack_and_source(self):
        active = {
            "packs": [{"pack_id": "installed", "pack_name": "Current", "source_ids": ["current_source"],
                       "source_count": 1, "load_policy": {"can_load_all_sources": True}}],
            "sources": [{"source_id": "current_source", "source_name": "Current source", "pack_id": "installed"}],
        }
        generated = {"packs": [
            {"pack_id": "installed", "pack_name": "Old", "description": "Useful background"},
            {"pack_id": "retired", "pack_name": "Retired"},
        ]}
        with (
            patch("mapmover.llm_tools.load_catalog", return_value=active),
            patch("mapmover.llm_tools.load_api_catalog", return_value=generated),
            patch("mapmover.llm_tools.load_api_pack_detail", return_value={"description": "Useful background"}),
        ):
            listed = execute_tool("list_packs", {})
            detail = execute_tool("get_pack_details", {"pack_id": "installed"})
            absent = execute_tool("get_pack_details", {"pack_id": "retired"})
            source_absent = execute_tool("list_source_metrics", {"source_id": "retired_source"})

        self.assertEqual([pack["pack_id"] for pack in listed["data"]["packs"]], ["installed"])
        self.assertEqual(listed["data"]["packs"][0]["pack_name"], "Current")
        self.assertEqual(detail["data"]["description"], "Useful background")
        self.assertEqual([source["source_id"] for source in detail["data"]["sources"]], ["current_source"])
        self.assertIn("Description: Useful background", format_tool_result_for_llm(detail))
        self.assertFalse(absent["success"])
        self.assertFalse(source_absent["success"])

    def test_provider_context_keeps_recent_referent_with_bounded_text(self):
        history = [
            {"role": "user", "content": "old " * 4000},
            {"role": "assistant", "content": "Demographic and health metrics for Africa"},
            {"role": "user", "content": "show all of those over time"},
        ]
        bounded = _bounded_chat_history(history)
        self.assertLessEqual(sum(len(item["content"]) for item in bounded), 6000)
        self.assertEqual(bounded[-1]["content"], "show all of those over time")
        self.assertIn("Demographic and health", bounded[-2]["content"])

        tool_text = format_tool_result_for_llm({"success": True, "data": {"context": "x" * 10000}})
        self.assertLessEqual(len(tool_text), MAX_TOOL_CONTEXT_CHARS + 65)
        self.assertIn("Result shortened", tool_text)

    def test_catalog_answers_require_grounded_followups(self):
        catalog = {
            "sources": [
                {
                    "source_id": "wildfires_events",
                    "source_name": "Wildfire Events",
                    "pack_id": "wildfires",
                    "scope": "global",
                    "temporal_coverage": {"start": "1930", "end": "2026"},
                    "geojson_shape": "event_shape",
                    "geographic_level": "event",
                }
            ]
        }
        conversions = {"regional_groupings": {}}
        with patch(
            "mapmover.runtime.order_taker_prompt.load_usa_admin",
            return_value={"state_abbreviations": {}},
        ):
            prompt = build_system_prompt_body(catalog, conversions)

        self.assertIn("2-4 concrete, answerable next questions", prompt)
        self.assertIn("grounded in the", prompt)
        self.assertIn("Do not end with a vague open-ended question", prompt)
        self.assertIn("show the largest wildfires in Canada since 2000", prompt)
        self.assertIn("When the user names a pack and asks what data it has or what to explore, call get_pack_details", prompt)


if __name__ == "__main__":
    unittest.main()
