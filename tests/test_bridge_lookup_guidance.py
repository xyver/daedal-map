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
    def setup_query(self, rows, coverage=None, system="test_system"):
        adapter = SimpleNamespace(system=system)
        bridge = SimpleNamespace(release_fingerprint="fp", runtime_sha256="sha",
                                 source_license={}, source_release="src-1")
        patches = [
            mock.patch.object(bridge_mcp, "get_external_adapter", return_value=adapter),
            mock.patch.object(bridge_mcp, "admitted_bridge", return_value=bridge),
            mock.patch.object(bridge_mcp, "identifier_matches", return_value=True),
            mock.patch.object(bridge_mcp, "lookup_external_edges_batch",
                              side_effect=lambda system, values, **kwargs: {values[0]: rows}),
            mock.patch.object(bridge_mcp, "_country_aliases_for_bridge_ids", return_value={}),
            mock.patch.dict(bridge_mcp._RECENT_BRIDGE_QUERIES, {}),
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
        self.assertNotIn("country_coverage", result)
        self.assertEqual(result["coverage_status"], "admitted_country_partition_present")
        self.assertEqual(result["release_filter_status"], "filters_applied")
        self.assertIn("Retry without the supplied release filters", result["lookup_guidance"])
        self.assertEqual(result["identity_status"], "none")

    def test_wikidata_discovery_describes_item_ids_without_overture_metadata(self):
        adapter = SimpleNamespace(system="wikidata", label="Wikidata", aliases=("qid",))
        bridge = SimpleNamespace(release_fingerprint="fp", runtime_sha256="sha", partitions=(),
                                 source_license={}, source_release="fixture")
        with (
            mock.patch.object(bridge_mcp, "admitted_bridge", return_value=bridge),
            mock.patch.object(bridge_mcp, "_record", return_value={}),
            mock.patch.object(bridge_mcp, "is_cloud_mode", return_value=False),
            mock.patch.object(bridge_mcp, "adapter_available", return_value=True),
        ):
            summary = bridge_mcp._summary(adapter)
        self.assertEqual(summary["supported_external_id_kind"], "wikidata_qid")
        self.assertNotIn("division_area_id_status", summary)
        self.assertNotIn("area_share_meaning", summary)

    def test_wikidata_empty_lookup_reports_only_verified_country_evidence(self):
        coverage = {"system": "wikidata", "source_families": ["region"],
                    "partition_count": 1, "internal_releases": ["geometry-fixture"]}
        self.setup_query([], [coverage], system="wikidata")
        result = bridge_mcp.query_bridge(system="wikidata", country_scope="FRA", external_id="Q90")
        self.assertEqual(result["lookup_interpretation"], "no_edge_match")
        self.assertEqual(result["identity_bindings"], [])
        self.assertEqual(result["country_coverage"], coverage)
        self.assertIn("city or municipality", result["lookup_guidance"])
        self.assertIn("does not establish", result["lookup_guidance"])

    def test_wikidata_unverified_coverage_does_not_claim_a_partition(self):
        self.setup_query([], system="wikidata")
        with mock.patch.object(bridge_mcp, "is_cloud_mode", return_value=True):
            result = bridge_mcp.query_bridge(system="wikidata", country_scope="FRA", external_id="Q90")
        self.assertEqual(result["coverage_status"], "coverage_unverified")
        self.assertNotIn("country_coverage", result)
        self.assertIn("No country partition is verified", result["lookup_guidance"])

    def test_wikidata_match_uses_only_equivalent_edges(self):
        self.setup_query([
            Edge(external_id="Q123", relationship_type="equivalent_identity"),
            Edge(external_id="Q123", loc_id="CAN-AB", relationship_type="contained_by"),
        ], system="wikidata")
        result = bridge_mcp.query_bridge(system="wikidata", country_scope="CAN", external_id="Q123")
        self.assertEqual(result["lookup_interpretation"], "identity_match")
        self.assertEqual(result["identity_status"], "unique")
        self.assertEqual(result["identity_bindings"], ["CAN-BC"])
        self.assertEqual(result["edge_count"], 2)
        self.assertNotIn("country_coverage", result)
        bridge_mcp.country_bridge_coverage.assert_not_called()

    def test_overture_reverse_miss_keeps_country_evidence_separate_from_identity(self):
        coverage = {"system": "overture_gers", "partition_count": 2,
                    "internal_releases": ["geom-1", "geom-2"]}
        self.setup_query([], [coverage], system="overture_gers")
        with mock.patch.object(bridge_mcp, "lookup_loc_id_edges_batch", return_value={}):
            result = bridge_mcp.query_bridge(system="overture_gers", country_scope="CAN", loc_id="CAN-AB")
        self.assertEqual(result["direction"], "loc_id_to_external")
        self.assertEqual(result["country_coverage"], coverage)
        self.assertEqual(result["identity_status"], "none")
        self.assertNotIn("internal_release", result)
        self.assertNotIn("Wikidata", result["lookup_guidance"])

    def test_wikidata_release_filters_never_advertise_unfiltered_coverage(self):
        self.setup_query([], [{"system": "wikidata", "internal_releases": ["geom-1"]}], system="wikidata")
        for filters in ({"internal_release": "geom-other"}, {"source_release": "other"},
                        {"internal_release": "geom-other", "source_release": "other"}):
            with self.subTest(filters=filters):
                result = bridge_mcp.query_bridge(system="wikidata", country_scope="JPN",
                                                 external_id="Q1490", **filters)
                self.assertEqual(result["release_filter_status"], "filters_applied")
                self.assertNotIn("country_coverage", result)
                self.assertNotIn("internal_releases", result)
                self.assertIn("Retry without", result["lookup_guidance"])

    def test_local_missing_partition_is_distinct_from_unavailable_artifact(self):
        self.setup_query([], system="overture_gers")
        query = dict(system="overture_gers", country_scope="BRA",
                     external_id="00000000-0000-0000-0000-000000000001")
        with mock.patch.object(bridge_mcp, "is_cloud_mode", return_value=False):
            result = bridge_mcp.query_bridge(**query)
        self.assertEqual(result["coverage_status"], "no_admitted_country_partition")
        self.assertNotIn("country_coverage", result)
        with mock.patch.object(bridge_mcp, "lookup_external_edges_batch", return_value=None):
            unavailable = bridge_mcp.query_bridge(**query)
        self.assertFalse(unavailable["ok"])
        self.assertEqual(unavailable["error"]["code"], "bridge_artifact_unavailable")
        self.assertNotIn("lookup_interpretation", unavailable)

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
