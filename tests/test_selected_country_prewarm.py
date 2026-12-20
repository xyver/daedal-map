from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from mapmover.runtime import admin_spine_query, reference_prewarm
from mapmover.runtime.geometry_storage_layout import country_admin_spine_root, country_reference_root


def _profile() -> dict:
    root = 'geometry/units/TST/releases/tst_release/selected'
    return {
        'country_code': 'TST', 'release_id': 'tst_release', 'release_version': '1.0.0',
        'release_status': 'published', 'canonical_runtime_namespace_required': True,
        'query_layout_manifest': root + '/serving_layout/manifest.json',
        'reference_graph_manifest': root + '/reference_graph/manifest.json',
        'detail_temporal_release': {'path': root + '/temporal_access', 'manifest_name': 'manifest.json'},
    }


def test_selected_country_layout_and_graph_follow_release_profile():
    profile = _profile()
    data_root = Path('data')
    assert country_admin_spine_root(data_root, 'TST', profile) == data_root / 'geometry/units/TST/releases/tst_release/selected/serving_layout'
    assert country_reference_root(data_root, 'TST', profile) == data_root / 'geometry/units/TST/releases/tst_release/selected/reference_graph'
    wrong = {**profile, 'query_layout_manifest': 'geometry/units/OTHER/releases/tst_release/selected/serving_layout/manifest.json'}
    assert country_admin_spine_root(data_root, 'TST', wrong) == data_root / 'geometry/countries/TST/admin_spine/serving/exact'


def test_country_layout_follows_the_admitted_revision_of_the_same_release():
    profile = {**_profile(), 'canonical_runtime_namespace_required': False}
    data_root = Path('data')
    base = Path('geometry/countries/TST/admin_spine/exact')
    layout = base / 'tst_release_v14'
    profile['query_layout_manifest'] = (layout / 'manifest.json').as_posix()
    assert country_admin_spine_root(data_root, 'TST', profile) == data_root / layout
    profile['query_layout_manifest'] = (base / 'unrelated_v14' / 'manifest.json').as_posix()
    assert country_admin_spine_root(data_root, 'TST', profile) == data_root / base / 'tst_release'


def test_cloud_layout_available_for_selected_country_only():
    profile = _profile()
    selected = Path(admin_spine_query.DATA_ROOT) / 'geometry/units/TST/releases/tst_release/selected/serving_layout'
    with (patch.object(admin_spine_query, 'is_cloud_mode', return_value=True),
          patch.object(admin_spine_query, 'layout_root', return_value=selected),
          patch.object(admin_spine_query, 'load_geometry_catalog', return_value={'country_profiles': [profile]}),
          patch.object(admin_spine_query, '_published_layout_manifest_available', return_value=True) as admitted):
        assert admin_spine_query.layout_available('TST')
        admitted.assert_called_once_with('TST', 'geometry/units/TST/releases/tst_release/selected/serving_layout/manifest.json')


def _selected_controls(release_unit=None):
    profile = _profile()
    paths = {
        'spatial_query_layout': profile['query_layout_manifest'],
        'reference_graph': profile['reference_graph_manifest'],
        'temporal_detail_access': profile['detail_temporal_release']['path'] + '/manifest.json',
    }
    content = {path: json.dumps({'role': role}).encode() for role, path in paths.items()}
    manifest = {
        'release_unit': release_unit if release_unit is not None else {'id': 'TST'},
        'release_id': 'tst_release', 'version': '1.0.0',
        'runtime': paths,
        'objects': [
            {'source_paths': [path], 'sha256': hashlib.sha256(body).hexdigest()}
            for path, body in content.items()
        ],
    }
    release_path = 'geometry/countries/TST/releases/1.0.0/manifest.json'
    content[release_path] = json.dumps(manifest).encode()
    return profile, content, release_path


@pytest.mark.parametrize('release_unit', [{'id': 'TST'}, 'TST'])
def test_selected_country_prewarm_admits_small_pinned_controls_only(release_unit):
    profile, content, release_path = _selected_controls(release_unit)
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: content[path]) as read,
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0) as pin):
        result = reference_prewarm.prewarm_country_routing_indexes({'country_profiles': [profile]})
    assert result['countries'] == ['TST']
    assert result['index_bytes'] == sum(map(len, content.values()))
    assert {call.args[0] for call in read.call_args_list} == set(content)
    assert set(pin.call_args.args[0]) == set(content) | {'geometry/geometry_catalog.json'}
    assert release_path in pin.call_args.args[0]


@pytest.mark.parametrize("inherited", [False, True])
def test_display_successor_uses_pinned_unit_detail_and_selected_graph(tmp_path, inherited):
    profile, content, path = _selected_controls()
    manifest = json.loads(content[path])
    graph = path.replace("manifest.json", "reference_graph/manifest.json")
    if inherited:
        graph = "geometry/units/TST/releases/tst_release/selected/runtime/reference_graph/manifest.json"
    old = manifest["runtime"]["reference_graph"]
    manifest["runtime"]["reference_graph"] = graph
    content[graph] = content.pop(old)
    for obj in manifest["objects"]:
        if obj["source_paths"] == [old]:
            obj["source_paths"] = [graph]
    if inherited:
        temporal = "geometry/units/TST/releases/tst_release/selected/temporal_access"
        control = temporal + "/release_manifest.json"
        content[control] = b'{"editions":[2025,2026]}'
        pin = hashlib.sha256(content[control]).hexdigest()
        manifest["runtime"]["temporal_detail_access"] = control
        manifest["objects"].append({"source_paths": [control], "sha256": pin})
        profile["detail_temporal_release"] = dict(path=temporal, manifest_name="release_manifest.json", sha256=pin)
    manifest.update(release_id="successor", detail_release_id="tst_release")
    content[path] = json.dumps(manifest).encode()
    profile.update(release_profile="selected_display", release_id="successor",
                   detail_release_id="tst_release", reference_graph_manifest=graph,
                   release_manifest_sha256=hashlib.sha256(content[path]).hexdigest())
    catalog = {"country_profiles": [profile]}
    assert country_reference_root(tmp_path, "TST", profile) == (tmp_path / graph).parent
    assert country_admin_spine_root(tmp_path, "TST", profile) == (tmp_path / profile["query_layout_manifest"]).parent
    with (patch.object(admin_spine_query, 'is_cloud_mode', return_value=True),
          patch.object(admin_spine_query, 'load_geometry_catalog', return_value=catalog),
          patch.object(admin_spine_query, '_published_layout_manifest_available', return_value=True) as admitted):
        assert admin_spine_query.layout_available("TST")
        admitted.assert_called_once_with("TST", profile["query_layout_manifest"])
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: content[path]),
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0)):
        assert reference_prewarm.prewarm_country_routing_indexes(catalog)["countries"] == ["TST"]
        if inherited:
            with patch.dict(profile["detail_temporal_release"], sha256="0" * 64):
                with pytest.raises(ValueError, match="lacks a release pin"):
                    reference_prewarm.prewarm_country_routing_indexes(catalog)
            with patch.dict(profile, reference_graph_manifest=graph.replace("tst_release", "unrelated")):
                with pytest.raises(ValueError, match="predecessor mismatch"):
                    reference_prewarm.prewarm_country_routing_indexes(catalog)
        content[path] += b" "
        with pytest.raises(ValueError, match="predecessor mismatch"):
            reference_prewarm.prewarm_country_routing_indexes(catalog)


def test_selected_country_prewarm_rejects_changed_control_bytes():
    profile, content, _ = _selected_controls()
    content[profile['reference_graph_manifest']] = b'changed after pin'
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: content[path]),
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0)):
        with pytest.raises(ValueError, match='hash mismatch'):
            reference_prewarm.prewarm_country_routing_indexes({'country_profiles': [profile]})


def test_stale_legacy_index_uses_catalog_selected_country_controls():
    profile = {
        'country_code': 'CAN', 'release_id': 'can_release', 'release_version': '1.3.7',
        'release_status': 'published',
        'query_layout_manifest': 'geometry/countries/CAN/admin_spine/exact/can_release_v2/manifest.json',
        'reference_graph_manifest': 'geometry/countries/CAN/releases/1.3.7/reference_graph/manifest.json',
    }
    index = {'release_unit': {'id': 'CAN'}, 'current': {'release_id': 'can_prior', 'version': '1.3.6'}}
    content = {'geometry/countries/CAN/index.json': json.dumps(index).encode()}
    for path in (profile['query_layout_manifest'], profile['reference_graph_manifest']):
        content[path] = json.dumps({'status': 'PASS', 'release_id': 'can_release'}).encode()
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: content[path]),
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0) as pin):
        result = reference_prewarm.prewarm_country_routing_indexes({'country_profiles': [profile]})
    assert result['countries'] == ['CAN']
    assert set(pin.call_args.args[0]) == set(content) | {'geometry/geometry_catalog.json'}


def test_selected_display_prewarm_accepts_detail_layout_only_when_outer_release_pins_it():
    profile = {
        'country_code': 'CAN', 'release_id': 'can_display', 'release_version': '1.4.0',
        'release_status': 'approved_for_publication', 'release_profile': 'selected_display',
        'detail_release_id': 'can_detail',
        'query_layout_manifest': 'geometry/countries/CAN/admin_spine/exact/can_detail/manifest.json',
        'reference_graph_manifest': 'geometry/countries/CAN/releases/1.4.0/reference_graph/manifest.json',
        'release_manifest_path': 'geometry/countries/CAN/releases/1.4.0/manifest.json',
    }
    controls = {
        profile['query_layout_manifest']: json.dumps({'status': 'PASS', 'release_id': 'can_detail'}).encode(),
        profile['reference_graph_manifest']: json.dumps({'status': 'PASS', 'release_id': 'can_display'}).encode(),
    }
    selected_manifest = {
        'release_id': 'can_display', 'version': '1.4.0',
        'objects': [
            {'source_paths': [path], 'sha256': hashlib.sha256(body).hexdigest()}
            for path, body in controls.items()
        ],
    }
    manifest_bytes = json.dumps(selected_manifest).encode()
    profile['release_manifest_sha256'] = hashlib.sha256(manifest_bytes).hexdigest()
    content = {
        'geometry/countries/CAN/index.json': json.dumps({
            'release_unit': {'id': 'CAN'},
            'current': {'release_id': 'can_prior', 'version': '1.3.6'},
        }).encode(),
        profile['release_manifest_path']: manifest_bytes,
        **controls,
    }
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: content[path]),
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0) as pin):
        result = reference_prewarm.prewarm_country_routing_indexes({'country_profiles': [profile]})
    assert result['countries'] == ['CAN']
    assert set(content).issubset(set(pin.call_args.args[0]))


def test_selected_display_prewarm_rejects_unpinned_detail_layout():
    profile = {
        'country_code': 'CAN', 'release_id': 'can_display', 'release_version': '1.4.0',
        'release_status': 'approved_for_publication', 'release_profile': 'selected_display',
        'detail_release_id': 'can_detail',
        'query_layout_manifest': 'geometry/countries/CAN/admin_spine/exact/can_detail/manifest.json',
        'reference_graph_manifest': 'geometry/countries/CAN/releases/1.4.0/reference_graph/manifest.json',
        'release_manifest_path': 'geometry/countries/CAN/releases/1.4.0/manifest.json',
    }
    controls = {
        profile['query_layout_manifest']: json.dumps({'status': 'PASS', 'release_id': 'can_detail'}).encode(),
        profile['reference_graph_manifest']: json.dumps({'status': 'PASS', 'release_id': 'can_display'}).encode(),
    }
    selected_manifest = {'release_id': 'can_display', 'version': '1.4.0', 'objects': []}
    manifest_bytes = json.dumps(selected_manifest).encode()
    profile['release_manifest_sha256'] = hashlib.sha256(manifest_bytes).hexdigest()
    content = {
        'geometry/countries/CAN/index.json': json.dumps({'release_unit': {'id': 'CAN'}, 'current': {}}).encode(),
        profile['release_manifest_path']: manifest_bytes,
        **controls,
    }
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: content[path]),
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0)):
        with pytest.raises(ValueError, match='catalog-selected control differs: CAN'):
            reference_prewarm.prewarm_country_routing_indexes({'country_profiles': [profile]})


def test_reference_identity_prewarm_skips_unselected_global_display():
    with (patch('mapmover.runtime.reference_prewarm.load_reference_dict', return_value={}),
          patch('mapmover.runtime.reference_prewarm.load_country_crosswalk', return_value={}),
          patch('mapmover.runtime.reference_prewarm.prewarm_shallow_identity_index', return_value=0),
          patch('mapmover.runtime.reference_prewarm.load_global_admin0_identities') as display,
          patch('mapmover.runtime.geometry_catalog.load_geometry_catalog', return_value={'runtime_query_layouts': {}})):
        result = reference_prewarm.prewarm_reference_identities()
    assert result['global_admin0_identities'] == 0
    display.assert_not_called()


def test_marine_prewarm_follows_selected_reference_graph_pin():
    graph_path = 'geometry/marine/releases/1.1.0/reference_graph/manifest.json'
    content = json.dumps({'status': 'PASS', 'release_id': 'marine_release'}).encode()
    marine_profile = {'release_unit_id': 'MARINE', 'active_release': {
        'publication_status': 'published', 'release_id': 'marine_release',
        'runtime_artifacts': {'reference_graph': {
            'path': graph_path, 'sha256': hashlib.sha256(content).hexdigest(),
        }},
    }}
    country_profile, country_content, _ = _selected_controls()
    country_content[graph_path] = content
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: country_content[path]) as read,
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0) as pin):
        result = reference_prewarm.prewarm_country_routing_indexes({
            'country_profiles': [country_profile], 'domain_profiles': [marine_profile],
        })
    assert result['marine_reference_bytes'] == len(content)
    assert any(call.args[0] == graph_path for call in read.call_args_list)
    assert graph_path in pin.call_args.args[0]


def test_global_component_prewarm_uses_selected_point_edition(tmp_path):
    profile, content, _ = _selected_controls()
    component = b'component-index'
    local = tmp_path / 'component_bbox_index.parquet'
    local.write_bytes(component)
    component_path = 'geometry/runtime/global_admin0_point/releases/1.1.1/component_bbox_index.parquet'
    catalog = {
        'country_profiles': [profile],
        'runtime_query_layouts': {'global_admin0_point': {
            'layout_id': 'global_admin0_point_query_v3',
            'point_bank': {'path': 'geometry/runtime/global_admin0_point/releases/1.1.1/point_bank.parquet'},
            'component_bbox_index': {'path': component_path, 'sha256': hashlib.sha256(component).hexdigest()},
            'full_release': {'version': '1.2.0'},
        }},
    }
    with (patch('mapmover.runtime.published_artifacts.artifact_ref', return_value=SimpleNamespace(prefix='published/')),
          patch('mapmover.runtime.published_artifacts.artifact_prefix', return_value='published/'),
          patch('mapmover.runtime.published_artifacts.artifact_cache_enabled', return_value=True),
          patch('mapmover.runtime.published_artifacts.read_artifact_bytes', side_effect=lambda path, lane: content[path]),
          patch('mapmover.runtime.published_artifacts.resolve_artifact_path', return_value=local),
          patch('mapmover.runtime.published_artifacts.pin_artifact_paths', return_value=0) as pin):
        result = reference_prewarm.prewarm_country_routing_indexes(catalog)
    assert result['global_component_bbox_bytes'] == len(component)
    assert component_path in pin.call_args.args[0]


def test_added_family_uses_its_own_graph_and_pinned_prior_layout(tmp_path):
    profile, content, path = _selected_controls()
    manifest = json.loads(content[path])
    layout = profile["query_layout_manifest"]
    graph = "geometry/units/TST/releases/added/selected/runtime/reference_graph/manifest.json"
    content[graph] = b'{"release_id":"added"}'
    manifest.update(release_id="added", detail_release_id="added",
                    runtime=dict(spatial_query_layout=layout, reference_graph=graph),
                    objects=[dict(source_paths=[key], sha256=hashlib.sha256(content[key]).hexdigest())
                             for key in (layout, graph)])
    content[path] = json.dumps(manifest).encode()
    profile.pop("detail_temporal_release")
    profile.update(release_profile="selected_display", release_id="added", detail_release_id="added",
                   reference_graph_manifest=graph, release_manifest_sha256=hashlib.sha256(content[path]).hexdigest(),
                   query_layout_manifest_sha256=hashlib.sha256(content[layout]).hexdigest(),
                   inherited_admin=dict(predecessor="tst_release", release_id="added",
                                        baseline_sha256="a" * 64, gate2_sha256="b" * 64))
    catalog = {"country_profiles": [profile]}
    assert country_reference_root(tmp_path, "TST", profile) == (tmp_path / graph).parent
    assert country_admin_spine_root(tmp_path, "TST", profile) == (tmp_path / layout).parent
    with (patch("mapmover.runtime.published_artifacts.artifact_ref", return_value=SimpleNamespace(prefix="published/")),
          patch("mapmover.runtime.published_artifacts.artifact_prefix", return_value="published/"),
          patch("mapmover.runtime.published_artifacts.artifact_cache_enabled", return_value=True),
          patch("mapmover.runtime.published_artifacts.read_artifact_bytes", side_effect=lambda path, lane: content[path]),
          patch("mapmover.runtime.published_artifacts.pin_artifact_paths", return_value=0)):
        assert reference_prewarm.prewarm_country_routing_indexes(catalog)["countries"] == ["TST"]
        with patch.dict(profile, query_layout_manifest_sha256="0" * 64):
            with pytest.raises(ValueError, match="layout pin differs"):
                reference_prewarm.prewarm_country_routing_indexes(catalog)
        with patch.dict(profile["inherited_admin"], predecessor="unrelated"):
            with pytest.raises(ValueError, match="Unbound inherited"):
                reference_prewarm.prewarm_country_routing_indexes(catalog)
