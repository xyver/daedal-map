"""Regression coverage for empty and non-identity Bridge MCP lookups."""
from dataclasses import dataclass
import unittest
from types import SimpleNamespace
from unittest import mock

from mapmover.runtime import bridge_mcp


@dataclass
class Edge:
    external_id: str = "external-1"
    loc_id: str = "CAN-BC"
    relationship_type: str = "overlaps"
    country: str = "CAN"
    source_release: str = "src-1"
    internal_release: str = "geom-1"
    geometry_confidence: float = 0.8


class BridgeLookupGuidanceTests(unittest.TestCase):
    def setup_query(self, rows, coverage=None):
        adapter = SimpleNamespace(system="test_system")
        bridge = SimpleNamespace(release_fingerprint="fp", runtime_sha256="sha",
                                 source_license={}, source_release="src-1")
        patches = [
            mock.patch.object(bridge_mcp, "get_external_adapter", return_value=adapter),
            mock.patch.object(bridge_mcp, "admitted_bridge", return_value=bridge),
            mock.patch.object(bridge_mcp, "identifier_matches", return_value=True),
            mock.patch.object(bridge_mcp, "lookup_external_edges_batch",
                              return_value={"external-1": rows}),
            mock.patch.object(bridge_mcp, "country_bridge_coverage", return_value=coverage or []),
            mock.patch.object(bridge_mcp, "_attach_edge_sources"),
        ]
        for patcher in patches:
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_empty_filtered_lookup_does_not_report_unfiltered_releases(self):
        self.setup_query([], [{"system": "test_system", "internal_releases": ["geom-1"]}])
        result = bridge_mcp.query_bridge(system="test_system", country_scope="CAN",
            external_id="external-1", source_release="src-other")
        self.assertNotIn("internal_releases", result)
        self.assertEqual(result["coverage_status"], "admitted_country_partition_present")
        self.assertEqual(result["release_filter_status"], "filters_applied")
        self.assertIn("Retry without the supplied release filters", result["lookup_guidance"])
        self.assertEqual(result["identity_status"], "none")

    def test_nonidentity_edges_are_not_presented_as_identity_matches(self):
        self.setup_query([Edge()], [{"system": "test_system", "internal_releases": ["geom-1"]}])
        result = bridge_mcp.query_bridge(system="test_system", country_scope="CAN",
            external_id="external-1")
        self.assertEqual(result["lookup_interpretation"], "relationship_only")
        self.assertEqual(result["identity_bindings"], [])
        self.assertFalse(result["edges"][0]["identity_binding"])
        self.assertIn("do not treat them as identity matches", result["lookup_guidance"])


if __name__ == "__main__":
    unittest.main()
