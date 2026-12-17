"""A filtered Display read must stay on its active lane for oversized row groups."""
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from mapmover.queries import geometry, points


class CloudDisplayMemoryTests(unittest.TestCase):
    def test_batches_keep_all_filters_and_projection(self):
        sink = pa.BufferOutputStream()
        rows = [
            dict(loc_id=str(i), admin_level=i % 2, parent_id=str(i % 3),
                 bbox_min_lat=i, bbox_max_lat=i+1, bbox_min_lon=0, bbox_max_lon=1,
                 geometry=bytes([i % 256])) for i in range(300)
        ]
        pq.write_table(pa.Table.from_pylist(rows), sink)
        source = pa.BufferReader(sink.getvalue())
        path = Path("geometry/countries/GBR/admin_0_3.parquet")
        with patch.object(geometry, "is_cloud_mode", return_value=True), \
             patch.object(geometry, "parquet_columns", return_value=set(rows[0])), \
             patch.object(geometry, "_DISPLAY_STREAM_THRESHOLD", 1), \
             patch.object(points, "_open_arrow_source", return_value=source) as opened:
            frame = geometry.read_display_bank(
                path, ["loc_id", "geometry"], admin_level=1, bbox=(0, 4, 1, 170),
                in_filters={"loc_id": ["1", "7", "10", "11", "133", "175"], "parent_id": ["1"]},
            )
        opened.assert_called_once_with(path)
        self.assertTrue(source.closed)
        self.assertEqual(frame.to_dict("records"), [
            {"loc_id": "7", "geometry": bytes([7])}, {"loc_id": "133", "geometry": bytes([133])},
        ])

    def test_no_retry_for_unfiltered_cloud_scan_or_unrelated_error(self):
        with patch.object(geometry, "is_cloud_mode", return_value=True), \
             patch.object(geometry, "parquet_columns", return_value={"loc_id"}), \
             patch.object(points, "_open_arrow_source") as opened:
            for error, filters in [("Out of Memory", None), ("Access denied", {"loc_id": ["1"]})]:
                with patch.object(geometry, "select_rows", side_effect=RuntimeError(error)), \
                     self.assertRaisesRegex(RuntimeError, error):
                    geometry.read_display_bank(Path("bank"), ["loc_id"], in_filters=filters)
            opened.assert_not_called()
