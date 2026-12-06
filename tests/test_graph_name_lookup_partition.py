from pathlib import Path
from unittest.mock import patch

from mapmover.runtime import graph_name_lookup, reference_graph


def test_place_name_alias_partition_resolves_published_path():
    graph_name_lookup._place_alias_partitions.cache_clear()
    root = Path("geometry/units/TST/releases/tst/selected/reference_graph")
    row = {
        "family": "place_or_municipality",
        "path": "geometry/units/TST/releases/tst/selected/reference_graph/aliases.parquet",
        "sha256": "a" * 64,
    }
    expected = Path("published/aliases.parquet")
    with (
        patch.object(graph_name_lookup.queries, "partition_index_rows", return_value=[row]),
        patch.object(reference_graph, "_published_partition_path", return_value=expected) as resolve,
    ):
        assert graph_name_lookup._place_alias_partitions(str(root)) == (
            (expected, "place_or_municipality"),
        )
    resolve.assert_called_once_with(root, row["path"], row["sha256"])
    graph_name_lookup._place_alias_partitions.cache_clear()
