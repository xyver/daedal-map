import json
import pytest
from contracts.catalog_products import is_paid, product_policy, tool_names
from contracts.catalog_prompts import prompt_definitions, render_prompt


def row(pid="storms", *, paid=False):
    return {"pack_id": pid, "product_policy": {
        "pricing": "paid" if paid else "free", "query_profile": "event_data",
        "prompts": [{"name": "count_events_in_range", "operation": "count_events"},
                    {"name": "peak_wind", "operation": "top_metric",
                     "source_id": "wind_events", "metric": "wind_speed"}]}}


def query(result):
    return json.loads(result["messages"][0]["content"]["text"].split("```json\n")[1].split("\n```")[0])["arguments"]


def test_catalog_only_new_pack_add_change_retire():
    packs = [row()]
    assert {r["name"] for r in prompt_definitions(packs)} == {"count_events_in_range", "peak_wind"}
    assert "get_event" in tool_names(packs[0])
    assert not is_paid(packs[0])
    packs[0]["product_policy"] = {"pricing": "paid", "query_profile": "standard_data"}
    assert is_paid(packs[0])
    assert "get_event" not in tool_names(packs[0])
    assert prompt_definitions(packs) == []
    assert render_prompt([], "peak_wind", {}) is None


def test_shared_prompts_restrict_to_facade_and_escape_arguments():
    packs = [row(), row("waves")]
    args = {"start": "2025", "end": "2026", "region_id": 'USA"```', "threshold_field": "wind_speed", "threshold_value": 0}
    result = query(render_prompt(packs, "count_events_in_range", args, "storms"))
    assert result["pack_id"] == "storms"
    assert result["filters"]["region_ids"] == [args["region_id"]]
    assert result["filters"]["compare"][0]["value"] == 0
    assert render_prompt(packs, "count_events_in_range", args) is None
    assert render_prompt(packs, "count_events_in_range", {**args, "pack_id": "waves"}, "storms") is None
    assert render_prompt(packs, "count_events_in_range", {**args, "threshold_value": "nan"}, "storms") is None
    assert not prompt_definitions(packs, "geography")
    result = query(render_prompt(packs, "peak_wind", {"start_date":"2025", "end_date":"2026"}, "waves"))
    assert result["source_id"] == "wind_events" and result["sort"][0]["field"] == "wind_speed"


@pytest.mark.parametrize("bad", [{}, {"pricing":"typo"}, {"pricing":"paid", "query_profile":"all"},
                                  {"pricing":"free","query_profile":"standard_data","prompts":["foo"]},
                                  {"pricing":"free","query_profile":"event_data","prompts":[{"name":"do_it","operation":"eval"}]}])
def test_invalid_product_policy_rejected(bad):
    with pytest.raises(ValueError):
        product_policy({"pack_id":"p","product_policy":bad},require_explicit=True)
