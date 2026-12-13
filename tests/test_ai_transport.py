import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from tools.ai.transport import ProviderFailure, run_anthropic_chat


class ExploreTransportTests(unittest.TestCase):
    def test_hosted_explore_uses_ai_transport(self):
        from mapmover.runtime.local_ai_extension import run_explore_chat

        fake_client = SimpleNamespace(messages=SimpleNamespace(create=lambda **_:
            SimpleNamespace(stop_reason="end_turn", content=[SimpleNamespace(text="Hosted ready")])))
        with (patch("anthropic.Anthropic", return_value=fake_client),
              patch("mapmover.runtime.local_ai_extension.os.getenv", return_value="")):
            answer = run_explore_chat(
                selection=SimpleNamespace(provider="anthropic", model="claude-haiku-4-5", temperature=0),
                system_prompt="Catalog", messages=[], tool_definitions=[], on_tool_call=lambda *_: "",
            )
        self.assertEqual(answer, "Hosted ready")

    def test_tool_turn_replays_full_assistant_content_and_returns_final_text(self):
        thinking = SimpleNamespace(type="thinking", thinking="Reason", signature="signed")
        tool = SimpleNamespace(type="tool_use", name="get_pack_details", input={"pack_id": "world_bank"}, id="tool-1")
        client = Mock()
        client.messages.create.side_effect = [
            SimpleNamespace(stop_reason="tool_use", content=[thinking, tool]),
            SimpleNamespace(stop_reason="end_turn", content=[SimpleNamespace(type="text", text="Found it")]),
        ]
        on_tool_call = Mock(return_value='{"pack_id":"world_bank"}')
        on_response = Mock()
        result = run_anthropic_chat(
            client=client, model="claude-sonnet-5", temperature=0,
            system_prompt="Available catalog", messages=[{"role": "user", "content": "Education?"}],
            tool_definitions=[{"name": "get_pack_details", "description": "Details", "parameters": {
                "pack_id": {"type": "string", "description": "Pack", "required": True}}}],
            on_tool_call=on_tool_call, on_response=on_response,
        )
        self.assertEqual(result, "Found it")
        self.assertEqual(client.messages.create.call_count, 2)
        second = client.messages.create.call_args_list[1].kwargs
        self.assertIs(second["messages"][1]["content"][0], thinking)
        self.assertEqual(second["messages"][2]["content"][0]["tool_use_id"], "tool-1")
        self.assertEqual(second["system"][0]["cache_control"], {"type": "ephemeral"})
        self.assertNotIn("temperature", second)
        on_tool_call.assert_called_once_with("get_pack_details", {"pack_id": "world_bank"}, 0)
        self.assertEqual(on_response.call_count, 2)

    def test_order_taker_hands_tools_to_ai_and_keeps_mapping_result_parsing(self):
        from mapmover.order_taker import interpret_request

        with (patch("mapmover.order_taker.load_catalog", return_value={"sources": []}),
              patch("mapmover.order_taker.load_conversions", return_value={}),
              patch("mapmover.order_taker.run_explore_chat", return_value='{"type":"clarify","message":"Which metric?"}') as ai,
              patch("mapmover.order_taker._conversation_anchor", return_value={})):
            result = interpret_request("Show education", system_prompt_builder=lambda *_: "Catalog summary",
                                       llm_selection=SimpleNamespace(provider="anthropic", model="test", temperature=0))
        self.assertEqual(result, {"type": "clarify", "message": "Which metric?"})
        self.assertIn("get_pack_details", {tool["name"] for tool in ai.call_args.kwargs["tool_definitions"]})
        self.assertEqual(ai.call_args.kwargs["system_prompt"], "Catalog summary")

    def test_provider_failure_is_classified_for_chat(self):
        from mapmover.runtime.chat_shared import build_provider_error_payload

        failure = ProviderFailure("anthropic_connection_error", "Explore unavailable", "Retry later")
        result = build_provider_error_payload(failure, lane="explore")
        self.assertEqual(result["error_code"], "anthropic_connection_error")
        self.assertEqual(result["retry_hint"], "Retry later")

    def test_explore_source_discovery_exposes_published_filter_choices(self):
        from mapmover.llm_tools import execute_tool, format_tool_result_for_llm

        source = {
            "source_id": "wildfires_events",
            "source_name": "Historical wildfire events",
            "description": "Published fire origins",
            "temporal_coverage": {"start": 1930, "end": 2026, "field": "year"},
            "filterable_fields": ["loc_id", "year"],
            "metrics": {"reported_area_ha": {"name": "Reported area (ha)"}},
        }
        with (
            patch("mapmover.llm_tools.load_catalog", return_value={"sources": [source]}),
            patch("mapmover.llm_tools.load_source_metadata", return_value={}),
        ):
            result = format_tool_result_for_llm(execute_tool("get_source_details", {"source_id": "wildfires_events"}))
        self.assertIn("Published fire origins", result)
        self.assertIn("1930", result)
        self.assertIn("Filter fields: loc_id, year", result)
        self.assertIn("reported_area_ha", result)


if __name__ == "__main__":
    unittest.main()
