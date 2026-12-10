import pandas as pd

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
