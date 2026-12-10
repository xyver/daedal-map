import pandas as pd

from contracts.mcp_tool_help import topic_help_payload
from mapmover.catalog_surface import classify_catalog_weather_alerts
from mapmover.routes.disasters import related
from mapmover.runtime import event_payload_service


def test_selected_graph_is_bound_to_active_builds(monkeypatch):
    digest = 'a' * 64
    path = f'global/disasters/link_builds/{digest}/links.parquet'
    catalog = {
        'packs': [{'pack_id': 'tsunamis', 'build_id': 'current'}],
        'disaster_links': {'sha256': digest, 'path': path, 'pack_builds': {'tsunamis': 'current'}},
    }
    monkeypatch.setattr(event_payload_service, 'load_catalog', lambda: catalog)
    assert event_payload_service.selected_disaster_links_path().as_posix().endswith(path)
    catalog['packs'][0]['build_id'] = 'successor'
    assert event_payload_service.selected_disaster_links_path() is None


def test_exact_tsunami_lookup_exposes_noaa_json_even_without_canonical_generator(monkeypatch):
    row = {"event_id": "noaa_ncei_hazel:2281", "source_earthquake_event_id": "5501"}
    monkeypatch.setattr(event_payload_service, "_resolve_event_record",
                        lambda *args, **kwargs: ({"pack_id": "tsunamis", "source_id": "tsunamis_events"}, row))
    payload = event_payload_service.get_event_payload(
        "noaa_ncei_hazel:2281", pack_id="tsunamis", source_id="tsunamis_events",
    )
    event = payload["event"]
    assert event["source_event_json_url"].endswith("/tsunamis/events/2281")
    assert event["generator_earthquake_source_json_url"].endswith("/earthquakes/5501")
    assert event["generator_earthquake_match_status"] == "noaa_only"


def test_chain_matches_use_event_id_even_when_all_events_share_a_place(monkeypatch):
    def edge(parent, child, parent_type, child_type):
        return {
            'parent_event_id': parent, 'child_event_id': child,
            'parent_event_type': parent_type, 'child_event_type': child_type,
            'parent_year': 2011, 'child_year': 2011, 'parent_title': None, 'child_title': None,
            'parent_loc_id': 'JPN', 'child_loc_id': 'JPN', 'link_type': 'triggered',
        }

    edges = pd.DataFrame([
        edge('q:1', 't:1', 'earthquake', 'tsunami'),
        edge('q:2', 't:2', 'earthquake', 'tsunami'),
        edge('v:1', 'q:1', 'volcano', 'earthquake'),
    ])
    monkeypatch.setattr(related, 'select_rows', lambda *args, **kwargs: edges)
    result, count = related._selected_graph_chains(
        'ignored', start='volcano', via='earthquake', end='tsunami', year_start=2011, year_end=2011, limit=10,
    )
    assert count == 1
    assert [row['event_id'] for row in result[0]['nodes']] == ['v:1', 'q:1', 't:1']


def test_disaster_help_routes_free_callers_to_an_event_endpoint():
    available = ("get_pack", "get_data")
    help_payload = topic_help_payload("disasters", available_tool_names=available)
    assert "get_event" not in help_payload["available_tools"]
    relationship_step = help_payload["workflow"]["steps"][-1]
    assert relationship_step["mcp_endpoint"].endswith("/mcp/data")
    assert relationship_step["arguments"]["include"] == ["relationships"]
    assert help_payload["relationship_lookup"]["url"].endswith("/event/{event_id}")


def test_nws_archive_has_weather_alert_tags_across_catalog_records():
    tagged = {"pack_id": "nws_alerts", "topic_tags": ["disasters", "warnings"]}
    tornadoes = {"pack_id": "tornadoes", "topic_tags": ["disasters"]}
    catalog = classify_catalog_weather_alerts({"packs": [tagged, tornadoes], "sources": [tagged]})
    assert catalog["packs"][0]["category"] == "alerts"
    assert catalog["sources"][0]["topic_tags"] == ["warnings", "weather alerts"]
    assert catalog["packs"][1] == tornadoes


def test_relationships_publish_exact_next_call_in_both_directions(monkeypatch):
    edge = {"parent_event_id": "storm:1", "child_event_id": "track:1",
            "parent_source_id": "ibtracs", "child_source_id": "spc",
            "parent_event_type": "hurricane", "child_event_type": "tornado",
            "link_type": "associated"}
    monkeypatch.setattr(event_payload_service, "selected_disaster_links_path", lambda: "selected.parquet")
    monkeypatch.setattr(event_payload_service, "parquet_available", lambda path: True)
    monkeypatch.setattr(event_payload_service, "load_catalog", lambda: {"sources": [
        {"source_id": "ibtracs", "pack_id": "hurricanes"},
        {"source_id": "spc", "pack_id": "tornadoes"},
    ]})
    monkeypatch.setattr(event_payload_service, "select_rows", lambda path, *, exact_filters, **kwargs:
                        pd.DataFrame([edge] if all(edge[key] == value for key, value in exact_filters.items()) else []))
    for anchor, event_id, direction, pack_id, source_id in [
        ("storm:1", "track:1", "outgoing", "tornadoes", "spc"),
        ("track:1", "storm:1", "incoming", "hurricanes", "ibtracs"),
    ]:
        links = event_payload_service._event_relationship_rows(anchor, depth=1, limit=10)["links"]
        assert len(links) == 1
        assert links[0]["direction"] == direction
        assert links[0]["next_call"] == {
            "tool": "get_event",
            "arguments": {"pack_id": pack_id, "source_id": source_id, "event_id": event_id,
                          "include": ["relationships"]},
        }
