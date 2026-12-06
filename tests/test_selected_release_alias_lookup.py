from pathlib import Path
from unittest.mock import patch

from mapmover.runtime import reference_graph


class AliasConnection:
    description = [(name,) for name in (
        "external_id", "reference_system", "loc_id", "country_scope",
    )]

    def __init__(self):
        self.sql = ""
        self.parameters = []

    def execute(self, sql, parameters):
        self.sql = sql
        self.parameters = parameters
        return self

    def fetchall(self):
        return [("TST-01", "public.tst.admin", "TST-01", "TST")]

    def close(self):
        pass


def test_selected_release_alias_partitions_replace_missing_discovery_index(tmp_path):
    root = tmp_path / "geometry" / "units" / "TST" / "releases" / "r1" / "selected" / "graph"
    connection = AliasConnection()
    manifest = {"status": "PASS", "graph_scope": "country", "country": "TST", "release_id": "r1"}
    with (
        patch.object(reference_graph, "DATA_ROOT", tmp_path),
        patch.object(reference_graph, "reference_graph_available", return_value=True),
        patch.object(reference_graph, "reference_graph_roots", return_value={"TST": root}),
        patch.object(reference_graph, "marine_reference_graph_root", return_value=None),
        patch.object(reference_graph, "global_reference_graph_root", return_value=None),
        patch.object(reference_graph, "_country_discovery_index_current", return_value=False),
        patch.object(reference_graph, "_graph_json", return_value=manifest),
        patch.object(reference_graph, "_selected_alias_paths", return_value=[Path("selected_alias.parquet")]),
        patch.object(reference_graph, "_table_source_for_roots", return_value="['selected_alias.parquet']") as source,
        patch.object(reference_graph, "_connection", return_value=connection),
    ):
        rows = reference_graph.indexed_public_alias_candidates(["TST-01"])
    assert rows == {"TST-01": [{"external_id": "TST-01", "reference_system": "public.tst.admin", "loc_id": "TST-01", "country_scope": "TST"}]}
    source.assert_called_once_with("aliases", [root], selected_paths=[Path("selected_alias.parquet")])
    assert "selected_alias.parquet" in connection.sql
    assert "? AS country_scope" in connection.sql
    assert "TST-01" in connection.parameters


def test_legacy_graph_without_discovery_index_remains_unavailable(tmp_path):
    root = tmp_path / "geometry" / "countries" / "TST" / "reference_graph"
    with (
        patch.object(reference_graph, "DATA_ROOT", tmp_path),
        patch.object(reference_graph, "reference_graph_available", return_value=True),
        patch.object(reference_graph, "reference_graph_roots", return_value={"TST": root}),
        patch.object(reference_graph, "marine_reference_graph_root", return_value=None),
        patch.object(reference_graph, "global_reference_graph_root", return_value=None),
        patch.object(reference_graph, "_country_discovery_index_current", return_value=False),
        patch.object(reference_graph, "_graph_json", return_value={"status": "PASS", "graph_scope": "country", "country": "TST", "release_id": "r1"}),
    ):
        assert reference_graph.indexed_public_alias_candidates(["TST-01"]) is None




def test_selected_alias_route_index_limits_payload_partitions():
    root = Path('geometry/units/TST/releases/r1/selected/graph')
    official = 'payload/postal/alias_00.parquet'
    public = 'payload/admin/alias_00.parquet'
    rows = [('usa.census.2020.zcta5.geoid', official), ('public.tst.admin', public)]
    paths = {official: Path('official.parquet'), public: Path('public.parquet')}
    with (
        patch.object(reference_graph, '_alias_system_index_rows', return_value=rows),
        patch.object(reference_graph, '_partition_source_map', return_value=paths),
    ):
        assert reference_graph._selected_alias_paths(root, prefixes=('public.',)) == [paths[public]]
        assert reference_graph._selected_alias_paths(root, systems=('usa.census.2020.zcta5.geoid',)) == [paths[official]]
        assert reference_graph._selected_alias_paths(root, prefixes=('daedalmap.public.',)) == []
