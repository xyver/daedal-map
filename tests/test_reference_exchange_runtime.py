from __future__ import annotations

import unittest
from unittest import mock

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pandas as pd

from mapmover.routes.geometry import router as geometry_router
from mapmover.runtime import reference_exchange
from mapmover.runtime.reference_exchange import (
    LOC_ID_SYSTEM,
    convert_reference,
    get_geometry_references,
    get_geometry_availability,
    geometry_supersession_notice,
    list_reference_systems,
    loc_id_references,
    resolve_reference,
    resolve_references_batch,
)
from mapmover.runtime.reference_identification import identify_reference_system
from mapmover.runtime.reference_graph import clear_reference_graph_cache
from mapmover.runtime.external_reference_adapters import ExternalReferenceEdge


class ReferenceExchangeRuntimeTests(unittest.TestCase):
    def test_native_identification_reads_levels_without_caller_hint(self) -> None:
        from mapmover.runtime import reference_identification as identification
        aliases = [{"reference_system": "admin.native_id", "external_id": value, "loc_id": loc}
                   for value, loc in [("AA01", "TST-A"), ("AA02", "TST-B")]]
        for levels, expected_status in [([2, 2], "matched"), ([1, 2], "mixed_geography"), ([None, None], "matched")]:
            with (
                self.subTest(levels=levels),
                mock.patch("mapmover.runtime.reference_graph.identify_aliases", return_value=aliases),
                mock.patch.object(identification, "_identity_metadata_for_loc_ids", return_value={
                    loc: {"loc_id": loc, "admin_level": level} for loc, level in zip(["TST-A", "TST-B"], levels)}),
                mock.patch.object(reference_exchange, "list_reference_systems", return_value={"ok": True, "systems": []}),
                mock.patch.object(identification, "admitted_external_adapters", return_value=[]),
            ):
                result = identify_reference_system(["AA01", "AA02"], country_scope="TST", expected={"system": "admin.native_id"})
            self.assertEqual(result["status"], expected_status)
            if levels == [2, 2]:
                self.assertEqual(result["recommended_binding"]["geo_level"], "admin_2")
            elif levels == [None, None]:
                self.assertIsNone(result["recommended_binding"]["geo_level"])

    def test_single_reverse_bridge_miss_classifies_invalid_loc_id(self) -> None:
        for resolved, code in [
            ({"ok": False, "error": {"code": "loc_id_not_found",
                                     "message": "unknown loc_id"}}, "loc_id_not_found"),
            ({"ok": True, "resolved_loc_id": "CAN-BC-5931"},
             "external_reference_not_found"),
        ]:
            with (
                self.subTest(code=code),
                mock.patch.object(reference_exchange, "adapter_available", return_value=True),
                mock.patch.object(reference_exchange, "lookup_loc_id_edges", return_value=[]),
                mock.patch.object(reference_exchange, "resolve_reference", return_value=resolved),
            ):
                result = convert_reference(from_system="loc_id", value="CAN-BC-5931",
                                           to_system="gers", iso3="CAN")
            self.assertFalse(result["ok"])
            self.assertEqual(result["error"]["code"], code)

    def test_indirect_crosswalk_reports_intermediate_denominator(self) -> None:
        resolved = {
            "ok": True, "match_type": "crosswalk_overlap", "resolved_loc_id": "USA-CA-037",
            "primary_match": {
                "source": {"loc_id": "USA-Z-90210"},
                "target": {"loc_id": "USA-CA-037"},
                "source_area_share": 1.0,
            },
        }
        references = [{"system": "overlay_nws_fire_weather_zone",
                       "value": "USA-NWSFZ-CAZ383", "role": "crosswalk_overlap",
                       "match_share": 0.166335,
                       "match_share_denominator": "intermediate_admin_area",
                       "measured_against_loc_id": "USA-CA-037"}]
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[]),
            mock.patch.object(reference_exchange, "resolve_reference", return_value=resolved),
            mock.patch.object(reference_exchange, "loc_id_references",
                              return_value={"ok": True, "references": references}),
        ):
            result = convert_reference(from_system="zip", value="90210",
                                       to_system="nws_fire", iso3="USA")
        self.assertTrue(result["ok"])
        self.assertEqual(result["conversion_path"]["source_loc_id"], "USA-Z-90210")
        self.assertEqual(result["conversion_path"]["intermediate_loc_id"], "USA-CA-037")
        self.assertFalse(result["conversion_path"]["direct_source_target_overlap_evaluated"])
        self.assertEqual(result["results"][0]["match_share_denominator"], "intermediate_admin_area")

    def test_census_rejection_distinguishes_state_prefix_from_format(self) -> None:
        for value, message in [("99999", "FIPS prefix: 99"), ("0603", "digit US Census GEOID"), ("06abc", "digit US Census GEOID")]:
            single = resolve_reference(from_system="us_census_geoid", value=value, iso3="USA")
            batch = resolve_references_batch([{"from_system": "us_census_geoid", "value": value, "iso3": "USA"}])[0]
            self.assertEqual(single["error"], batch["error"])
            self.assertEqual(single["error"]["code"], "invalid_census_geoid")
            self.assertIn(message, single["error"]["message"])

    def test_admin_name_conversion_batch_accepts_transport_crosswalk_selector(self) -> None:
        requests = [
            {"from_system": "admin_boundary", "value": name, "iso3": "DEU",
             "country_hint": "DEU", "crosswalk_id": None}
            for name in ("Koeln", "Bonn", "not-a-place")
        ]
        def resolve_name(value, **kwargs):
            loc_id = {"Koeln": "DEU-05-3", "Bonn": "DEU-05-314"}.get(value)
            return {"ok": bool(loc_id), "resolved_loc_id": loc_id,
                    "error": None if loc_id else {"code": "reference_not_found", "message": "No name match"}}
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[]),
            mock.patch.object(reference_exchange, "_first_crosswalk_artifact", return_value=None),
            mock.patch.object(reference_exchange, "_admin_text_result", side_effect=resolve_name),
        ):
            results = reference_exchange.convert_references_batch(requests)
        self.assertEqual([row["ok"] for row in results], [True, True, False])
        self.assertEqual([row["results"][0]["value"] for row in results[:2]], ["DEU-05-3", "DEU-05-314"])
        self.assertEqual(results[2]["error"]["code"], "reference_not_found")

    def test_conversion_preserves_source_ambiguity_for_single_and_batch(self) -> None:
        source = {"ok": False, "error": {"code": "ambiguous_name", "message": "Choose a state"},
                  "candidates": [{"loc_id": "USA-IL-167"}, {"loc_id": "USA-MA-013"}]}
        request = {"from_system": "admin_boundary", "value": "Springfield", "iso3": "USA"}
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[]),
            mock.patch.object(reference_exchange, "_first_crosswalk_artifact", return_value=None),
            mock.patch.object(reference_exchange, "_admin_text_result", return_value=source),
        ):
            results = [convert_reference(**request), reference_exchange.convert_references_batch([request])[0]]
        for result in results:
            self.assertFalse(result["ok"])
            self.assertEqual(result["error"], source["error"])
            self.assertEqual(result["from"]["candidates"], source["candidates"])

    def test_fips_alias_resolves_through_census_geoid(self) -> None:
        payload = resolve_reference(from_system="fips", value="51059", iso3="USA")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["from_system"], "us_census_geoid")
        self.assertEqual(payload["resolved_loc_id"], "USA-VA-059")

    def test_numeric_admin_boundary_uses_existing_fips_identity(self) -> None:
        payload = resolve_reference(from_system="admin_boundary", value="51059", iso3="USA")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["from_system"], "admin_boundary")
        self.assertEqual(payload["resolved_loc_id"], "USA-VA-059")
        self.assertEqual(payload["match_type"], "fips_exact_identifier_crosswalk")

    def test_admin_name_alias_uses_admin_text_resolution(self) -> None:
        with mock.patch.object(reference_exchange, "_admin_text_result", return_value={
            "ok": True,
            "from_system": "admin_boundary",
            "resolved_loc_id": "USA-VA-059",
        }) as resolver:
            payload = resolve_reference(
                from_system="admin_name",
                value="Fairfax County",
                country_hint="USA",
                admin_level_hint=2,
            )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["from_system"], "admin_boundary")
        resolver.assert_called_once_with(
            "Fairfax County",
            country_hint="USA",
            admin_level_hint=2,
            request_system="admin_boundary",
        )

    def test_zip_alias_resolves_to_canonical_postal_identity(self) -> None:
        payload = convert_reference(from_system="zip", value="22030", iso3="USA")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["from"]["from_system"], "usa.census.2020.zcta5.geoid")
        self.assertEqual(payload["from"]["resolved_loc_id"], "USA-VA-059-492000-POSTAL-22030")
        self.assertEqual(payload["results"][0]["value"], "USA-VA-059-492000-POSTAL-22030")

        batched = reference_exchange.convert_references_batch([
            {"from_system": "zip", "value": "22030", "iso3": "USA"},
        ])
        self.assertEqual(batched[0]["results"][0]["value"], "USA-VA-059-492000-POSTAL-22030")

    def test_gers_round_trip_uses_bundled_preferred_lookup_and_keeps_bridge_id(self) -> None:
        gers = "24bc6352-7e6d-4841-8b92-7611ff5000ce"
        bridge_id = "CAN-G182249235B24619009834807"
        edge = ExternalReferenceEdge(
            external_id=gers, loc_id=bridge_id, relationship_type="equivalent_identity",
            is_primary=True, source_release="2026-07-22.0", internal_release="geoboundaries_global_bank",
            country="CAN", source_level=1, external_subtype="region",
            identity_confidence="high", geometry_confidence=0.99,
            external_name="British Columbia", loc_name="British Columbia",
        )
        request = {"from_system": "gers", "value": gers, "to_system": "loc_id", "iso3": "CAN"}
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[]),
            mock.patch.object(reference_exchange, "adapter_available", return_value=True),
            mock.patch.object(reference_exchange, "lookup_external_edges", return_value=[edge]),
            mock.patch.object(reference_exchange, "lookup_external_edges_batch", return_value={gers: [edge]}),
            mock.patch.object(reference_exchange, "country_loc_id_aliases",
                              return_value={bridge_id: "CAN-BC"}),
        ):
            single = convert_reference(**request)
            batch = reference_exchange.convert_references_batch([request])[0]
        for result in (single, batch):
            self.assertEqual(result["results"][0]["value"], "CAN-BC")
            self.assertEqual(result["from"]["bridge_loc_id"], bridge_id)
            self.assertEqual(result["from"]["identity_translation"]["source"],
                             "bridge_bundled_global_to_preferred_lookup")
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[]),
            mock.patch.object(reference_exchange, "adapter_available", return_value=True),
            mock.patch.object(reference_exchange, "lookup_external_edges", return_value=[edge]),
            mock.patch.object(reference_exchange, "country_loc_id_aliases", return_value={}),
        ):
            untranslated = convert_reference(**request)
        self.assertEqual(untranslated["results"][0]["value"], bridge_id)
        self.assertNotIn("identity_translation", untranslated["from"])

    def test_forward_bridge_relationship_exposes_overlap_classification(self) -> None:
        gers = "506017c0-8932-44b5-b82c-92f9dcffdcf1"
        edges = [
            ExternalReferenceEdge(
                external_id=gers, loc_id="USA-UT", relationship_type="equivalent_identity",
                is_primary=True, source_release="2026-07-22.0", internal_release="us-v1",
                country="USA", source_level=1, external_subtype="region",
                identity_confidence="high", geometry_confidence=0.9999,
                external_name="Utah", loc_name="Utah",
            ),
            ExternalReferenceEdge(
                external_id=gers, loc_id="USA-AZ", relationship_type="overlaps",
                is_primary=False, source_release="2026-07-22.0", internal_release="us-v1",
                country="USA", source_level=1, external_subtype="region",
                identity_confidence="none", geometry_confidence=0.0,
                external_name="Utah", loc_name="Arizona",
                our_area_share=0.0, their_area_share=0.0,
            ),
        ]
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[]),
            mock.patch.object(reference_exchange, "adapter_available", return_value=True),
            mock.patch.object(reference_exchange, "lookup_external_edges", return_value=edges),
        ):
            result = convert_reference(from_system="gers", value=gers, to_system="loc_id", iso3="USA")
        self.assertEqual(result["from"]["relationships"][0]["area_overlap_status"],
                         "indeterminate_rounded_zero_or_boundary_contact")
        self.assertEqual(result["from"]["relationships"][0]["loc_area_share"], 0.0)

    def test_external_reference_batch_queries_shared_partition_once(self) -> None:
        first = "11111111-1111-1111-1111-111111111111"
        second = "22222222-2222-2222-2222-222222222222"
        edges = [
            ExternalReferenceEdge(
                external_id=first, loc_id="CAN-AB", relationship_type="equivalent_identity",
                is_primary=True, source_release="gers-v1", internal_release="can-v1",
                country="CAN", source_level=1, external_subtype="region",
                identity_confidence="high", geometry_confidence=1.0,
                external_name="Alberta", loc_name="Alberta",
            ),
            ExternalReferenceEdge(
                external_id=second, loc_id="CAN-BC", relationship_type="equivalent_identity",
                is_primary=True, source_release="gers-v1", internal_release="can-v1",
                country="CAN", source_level=1, external_subtype="region",
                identity_confidence="high", geometry_confidence=1.0,
                external_name="British Columbia", loc_name="British Columbia",
            ),
        ]
        requests = [
            {"from_system": "gers", "value": first, "country_hint": "CAN"},
            {"from_system": "gers", "value": second, "country_hint": "CAN"},
        ]
        with (
            mock.patch.object(reference_exchange, "lookup_external_edges_batch", return_value={
                first: [edges[0]], second: [edges[1]],
            }) as query,
        ):
            results = resolve_references_batch(requests)

        query.assert_called_once_with(
            "overture_gers", [first, second],
            source_release=None, internal_release=None, country_scope="CAN",
        )
        self.assertEqual([row["resolved_loc_id"] for row in results], ["CAN-AB", "CAN-BC"])
        self.assertEqual(results[0]["overture_release"], "gers-v1")

    def test_external_target_conversion_queries_reverse_bridge_once(self) -> None:
        edges = {
            "CAN-AB": [ExternalReferenceEdge(
                external_id="11111111-1111-1111-1111-111111111111",
                loc_id="CAN-AB", relationship_type="equivalent_identity",
                is_primary=True, source_release="gers-v1", internal_release="can-v1",
                country="CAN", source_level=1, external_subtype="region",
                identity_confidence="high", geometry_confidence=1.0,
                external_name="Alberta", loc_name="Alberta",
            )],
            "CAN-BC": [ExternalReferenceEdge(
                external_id="22222222-2222-2222-2222-222222222222",
                loc_id="CAN-BC", relationship_type="equivalent_identity",
                is_primary=True, source_release="gers-v1", internal_release="can-v1",
                country="CAN", source_level=1, external_subtype="region",
                identity_confidence="high", geometry_confidence=1.0,
                external_name="British Columbia", loc_name="British Columbia",
            )],
        }
        requests = [
            {"from_system": "admin.native_id", "value": "48", "to_system": "gers", "iso3": "CAN"},
            {"from_system": "admin.native_id", "value": "59", "to_system": "gers", "iso3": "CAN"},
        ]
        resolved = [
            {"ok": True, "resolved_loc_id": "CAN-AB"},
            {"ok": True, "resolved_loc_id": "CAN-BC"},
        ]
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[]),
            mock.patch.object(reference_exchange, "resolve_references_batch", return_value=resolved) as resolve_batch,
            mock.patch.object(reference_exchange, "get_external_adapter", return_value=object()),
            mock.patch.object(reference_exchange, "lookup_loc_id_edges_batch", return_value=edges) as reverse_query,
        ):
            results = reference_exchange.convert_references_batch(requests)

        resolve_batch.assert_called_once()
        reverse_query.assert_called_once_with(
            "overture_gers", ["CAN-AB", "CAN-BC"],
            country_scope="CAN", source_release=None, internal_release=None, limit=10,
        )
        self.assertEqual(
            [row["results"][0]["value"] for row in results],
            [
                "11111111-1111-1111-1111-111111111111",
                "22222222-2222-2222-2222-222222222222",
            ],
        )

    def test_direct_conversion_batch_scans_relationship_artifact_once(self) -> None:
        record = {
            "crosswalk_id": "zip-to-county",
            "source_system": "overlay_zcta",
            "target_system": "admin_2",
            "source_family_id": "zcta",
            "execution_strategy": "direct_relationship_artifact",
            "artifact_path": "test/zip-to-county.parquet",
            "relationship_vintage": "2020",
            "cardinality": "many_to_many",
        }
        frame = pd.DataFrame([
            {
                "source_loc_id": "USA-Z-00601", "source_id": "00601", "source_name": "00601",
                "target_loc_id": "USA-PR-001", "target_id": "72001", "target_name": "Adjuntas",
                "rank_by_source_area": 1, "is_primary": True,
            },
            {
                "source_loc_id": "USA-Z-00602", "source_id": "00602", "source_name": "00602",
                "target_loc_id": "USA-PR-003", "target_id": "72003", "target_name": "Aguada",
                "rank_by_source_area": 1, "is_primary": True,
            },
        ])
        requests = [
            {"from_system": "zip", "value": "00601", "to_system": "admin_2", "iso3": "USA"},
            {"from_system": "zip", "value": "00602", "to_system": "admin_2", "iso3": "USA"},
        ]
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[record]),
            mock.patch.object(reference_exchange, "is_cloud_mode", return_value=True),
            mock.patch.object(reference_exchange, "_select_direct_crosswalk_rows", return_value=frame) as scan,
            mock.patch.object(reference_exchange, "resolve_references_batch") as fallback,
        ):
            results = reference_exchange.convert_references_batch(requests)

        scan.assert_called_once()
        self.assertEqual(scan.call_args.kwargs["input_column"], "source_loc_id")
        self.assertEqual(scan.call_args.kwargs["normalized_values"], ["USA-Z-00601", "USA-Z-00602"])
        self.assertEqual(scan.call_args.kwargs["raw_values"], ["00601", "00602"])
        fallback.assert_not_called()
        self.assertEqual([row["loc_id"] for row in results], ["USA-Z-00601", "USA-Z-00602"])

    def test_ambiguous_direct_route_fails_before_payload_read(self) -> None:
        records = [
            {"crosswalk_id": crosswalk_id, "source_system": "overlay_zcta", "target_system": "admin_3",
             "execution_strategy": "direct_relationship_artifact", "artifact_path": f"test/{crosswalk_id}.parquet"}
            for crosswalk_id in ("tract-a", "tract-b")
        ]
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=records),
            mock.patch.object(reference_exchange, "_select_direct_crosswalk_rows") as scan,
            mock.patch.object(reference_exchange, "resolve_reference") as other_route,
        ):
            result = convert_reference(from_system="zip", value="00601", to_system="admin_3", iso3="USA")
        self.assertEqual(result["error"]["code"], "crosswalk_route_ambiguous")
        self.assertIn("tract-a", result["error"]["message"])
        scan.assert_not_called()
        other_route.assert_not_called()

    def test_direct_route_miss_does_not_try_another_reader(self) -> None:
        record = {"crosswalk_id": "one", "source_system": "overlay_zcta", "target_system": "admin_2",
                  "execution_strategy": "direct_relationship_artifact", "artifact_path": "test/one.parquet"}
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[record]),
            mock.patch.object(reference_exchange, "is_cloud_mode", return_value=True),
            mock.patch.object(reference_exchange, "_select_direct_crosswalk_rows", return_value=pd.DataFrame()) as scan,
            mock.patch.object(reference_exchange, "resolve_reference") as other_route,
        ):
            result = convert_reference(from_system="zip", value="00601", to_system="admin_2", iso3="USA")
        self.assertEqual(result["error"]["code"], "crosswalk_not_found")
        scan.assert_called_once()
        other_route.assert_not_called()

    def test_unknown_crosswalk_id_fails_before_payload_read(self) -> None:
        record = {"crosswalk_id": "one", "source_system": "overlay_zcta", "target_system": "admin_2",
                  "execution_strategy": "direct_relationship_artifact", "artifact_path": "test/one.parquet"}
        with (
            mock.patch.object(reference_exchange, "_catalog_crosswalks", return_value=[record]),
            mock.patch.object(reference_exchange, "_select_direct_crosswalk_rows") as scan,
        ):
            result = convert_reference(from_system="zip", value="00601", to_system="admin_2",
                                       iso3="USA", crosswalk_id="wrong")
        self.assertEqual(result["error"]["code"], "crosswalk_route_invalid")
        scan.assert_not_called()

    def test_direct_crosswalk_combines_canonical_and_raw_ids_in_one_sql_read(self) -> None:
        with mock.patch.object(reference_exchange, "run_df", return_value=pd.DataFrame()) as read:
            reference_exchange._select_direct_crosswalk_rows(
                "one.parquet", input_column="source_loc_id", normalized_values=["USA-Z-00601"],
                raw_values=["00601"], rank_column="rank_by_source_area", limit=5,
            )
        read.assert_called_once()
        self.assertIn('"source_loc_id" IN (?) OR "source_id" IN (?)', read.call_args.args[0])

    def test_global_admin0_batch_uses_compact_identity_index_once(self) -> None:
        requests = [
            {"from_system": "geoboundaries.code", "value": "afg", "target_admin_level": "admin_0"},
            {"from_system": "geoboundaries.code", "value": "SEAR", "target_admin_level": "admin_0"},
            {"from_system": "geoboundaries.code", "value": "ALB", "target_admin_level": "admin_0"},
        ]
        identities = {
            "AFG": pd.Series({"loc_id": "AFG", "name": "Afghanistan"}),
            "ALB": pd.Series({"loc_id": "ALB", "name": "Albania"}),
        }
        with (
            mock.patch(
                "mapmover.runtime.global_admin0_query.load_global_admin0_identities",
                return_value=identities,
            ) as identity_mock,
            mock.patch(
                "mapmover.runtime.reference_graph.identify_aliases",
                side_effect=AssertionError("global Admin0 codes must not open the reference graph"),
            ),
        ):
            results = resolve_references_batch(requests)

        identity_mock.assert_called_once_with(["AFG", "SEAR", "ALB"])
        self.assertEqual(results[0]["resolved_loc_id"], "AFG")
        self.assertEqual(results[2]["resolved_loc_id"], "ALB")
        self.assertEqual(results[0]["admin_level"], "admin_0")
        self.assertFalse(results[1]["ok"])
        self.assertEqual(results[1]["error"]["code"], "admin_spine_match_not_found")

    def test_census_batch_matches_admin_spine_once_and_preserves_mismatches(self) -> None:
        requests = [
            {"from_system": "census_geoid", "value": "37185", "iso3": "USA", "target_admin_level": "admin_2"},
            {"from_system": "census_geoid", "value": "09110", "iso3": "USA", "target_admin_level": "admin_2"},
            {"from_system": "census_geoid", "value": "37199", "iso3": "USA", "target_admin_level": "admin_2"},
        ]
        identities = [
            {"loc_id": "USA-NC-185", "admin_level": 2},
            {"loc_id": "USA-NC-199", "admin_level": 2},
        ]

        with mock.patch(
            "mapmover.runtime.admin_spine_query.load_rows_by_loc_ids",
            return_value=pd.DataFrame(identities),
        ) as identity_mock:
            results = resolve_references_batch(requests)

        identity_mock.assert_called_once_with(
            "USA",
            ["USA-NC-185", "USA-CT-110", "USA-NC-199"],
            columns=["admin_level"],
        )
        self.assertEqual(results[0]["resolved_loc_id"], "USA-NC-185")
        self.assertEqual(results[2]["resolved_loc_id"], "USA-NC-199")
        self.assertFalse(results[1]["ok"])
        self.assertEqual(results[1]["error"]["code"], "admin_spine_match_not_found")

    def test_native_admin_batch_uses_narrow_alias_and_route_indexes_once(self) -> None:
        requests = [
            {"from_system": "admin.native_id", "value": "10", "iso3": "CAN", "target_admin_level": "admin_1"},
            {"from_system": "admin.native_id", "value": "99", "iso3": "CAN", "target_admin_level": "admin_1"},
        ]
        aliases = [{"reference_system": "admin.native_id", "external_id": "10", "loc_id": "CAN-NL"}]
        nodes = pd.DataFrame([{"loc_id": "CAN-NL", "admin_level": 1, "admin_1_loc_id": "CAN-NL"}])

        with (
            mock.patch("mapmover.runtime.reference_graph.identify_aliases", return_value=aliases) as alias_mock,
            mock.patch("mapmover.runtime.admin_spine_query.load_route_rows_by_loc_ids", return_value=nodes) as identity_mock,
        ):
            results = resolve_references_batch(requests)

        alias_mock.assert_called_once_with(
            ["10", "99"], iso3="CAN", reference_system="admin.native_id", limit=500,
        )
        identity_mock.assert_called_once_with("CAN", ["CAN-NL"])
        self.assertEqual(results[0]["resolved_loc_id"], "CAN-NL")
        self.assertEqual(results[0]["admin_level"], "admin_1")
        self.assertFalse(results[1]["ok"])
        self.assertEqual(results[1]["error"]["code"], "admin_spine_match_not_found")

    def test_single_native_admin_conversion_uses_country_index_only(self) -> None:
        aliases = [{"reference_system": "admin.native_id", "external_id": "35204616019",
                    "loc_id": "CAN-ON-3520-005-4616-019"}]
        with (
            mock.patch("mapmover.runtime.reference_graph.identify_aliases", return_value=aliases) as identify,
            mock.patch("mapmover.runtime.reference_graph.resolve_alias", side_effect=AssertionError("broad graph route")),
        ):
            payload = convert_reference(from_system="admin.native_id", value="35204616019", iso3="CAN")
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["results"][0]["value"], "CAN-ON-3520-005-4616-019")
        identify.assert_called_once_with(
            ["35204616019"], iso3="CAN", reference_system="admin.native_id", limit=11,
        )

    def test_selected_graph_alias_source_converts_to_loc_id(self) -> None:
        from mapmover.runtime.reference_exchange import reference_source_admission_error

        source = "can.statcan.2025.csduid"
        with (
            mock.patch("mapmover.runtime.reference_graph.exact_alias_system_route_available", return_value=True),
            mock.patch("mapmover.runtime.reference_exchange._first_crosswalk_artifact", return_value=None),
            mock.patch("mapmover.runtime.reference_exchange._direct_crosswalk_matches", return_value=(None, [])),
            mock.patch("mapmover.runtime.reference_graph.resolve_alias",
                       return_value=[{"loc_id": "CAN-BC-5915-022", "external_id": "5915022"}]) as resolve,
            mock.patch("mapmover.runtime.reference_graph.identity",
                       return_value={"loc_id": "CAN-BC-5915-022", "family": "administrative"}),
        ):
            self.assertIsNone(reference_source_admission_error(source, "CAN"))
            payload = convert_reference(from_system=source, value="5915022", iso3="CAN")
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["results"][0]["value"], "CAN-BC-5915-022")
        resolve.assert_called_once_with(source, "5915022", limit=10, iso3="CAN")

    def test_unknown_conversion_source_fails_before_reference_graph(self) -> None:
        with mock.patch("mapmover.runtime.reference_graph.resolve_alias", side_effect=AssertionError("graph search")):
            payload = convert_reference(
                from_system="not_a_published_system", value="abc", to_system="admin_2", iso3="CAN",
            )
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "unsupported_source_system")

    def test_unknown_conversion_target_fails_before_source_lookup(self) -> None:
        with mock.patch("mapmover.runtime.reference_graph.identify_aliases", side_effect=AssertionError("source lookup")):
            payload = convert_reference(
                from_system="admin.native_id", value="35204616019", to_system="not_published", iso3="CAN",
            )
        self.assertFalse(payload["ok"])
        self.assertEqual(payload["error"]["code"], "unsupported_target_system")

    def test_supersession_notice_keeps_requested_geometry_primary(self) -> None:
        notice = geometry_supersession_notice(
            "USA-CT-OLD",
            {
                "valid_to": "2022-12-31",
                "superseded_by": "USA-CT-NEW",
            },
        )

        self.assertEqual(notice["requested_loc_id"], "USA-CT-OLD")
        self.assertEqual(notice["successor_loc_id"], "USA-CT-NEW")
        self.assertFalse(notice["successor_included"])
        self.assertTrue(notice["requires_explicit_selection"])
        self.assertEqual(
            notice["prompt"],
            "This has been superseded by USA-CT-NEW. Would you like that instead?",
        )

    def test_geometry_response_returns_historical_record_before_successor_choice(self) -> None:
        requested = "USA-CT-OLD"
        row = {
            "loc_id": requested,
            "admin_level": 2,
            "name": "Historical Connecticut county",
            "valid_to": "2022-12-31",
            "superseded_by": "USA-CT-NEW",
            "has_polygon": True,
        }
        with (
            mock.patch.object(reference_exchange, "get_selection_geometry_metadata", return_value=[row]),
            mock.patch.object(reference_exchange, "get_location_info", return_value=row),
        ):
            payload = get_geometry_references([requested], include_polygon=False)

        result = payload["results"][0]
        self.assertEqual(result["loc_id"], requested)
        self.assertEqual(result["name"], "Historical Connecticut county")
        self.assertEqual(result["supersession"]["successor_loc_id"], "USA-CT-NEW")
        self.assertFalse(result["supersession"]["successor_included"])

    def test_geometry_metadata_response_preserves_source_material_lineage(self) -> None:
        row = {
            "loc_id": "CAN-ON",
            "admin_level": 1,
            "name": "Ontario",
            "has_polygon": True,
            "bank_id": "can_admin1_statcan_2021",
            "material_id": "can_admin1_statcan_2021",
            "release_id": "can_geometry_1_3_4",
            "source_id": "statistics_canada_boundary_files",
            "source_vintage": "2021",
        }
        with mock.patch.object(
            reference_exchange, "get_selection_geometry_metadata", return_value=[row],
        ):
            payload = get_geometry_references(
                ["CAN-ON"], include_polygon=False, include_info=False,
            )

        self.assertEqual(payload["results"][0]["lineage"], {
            "material_id": "can_admin1_statcan_2021",
            "bank_id": "can_admin1_statcan_2021",
            "release_id": "can_geometry_1_3_4",
            "source_id": "statistics_canada_boundary_files",
            "source_vintage": "2021",
        })

    def test_geometry_polygon_does_not_include_successor_shape(self) -> None:
        requested = "USA-CT-OLD"
        feature = {
            "type": "Feature",
            "properties": {
                "loc_id": requested,
                "admin_level": 2,
                "name": "Historical Connecticut county",
                "valid_to": "2022-12-31",
                "superseded_by": "USA-CT-NEW",
            },
            "geometry": {
                "type": "Polygon",
                "coordinates": [[[-73.0, 41.0], [-72.0, 41.0], [-73.0, 41.0]]],
            },
        }
        with mock.patch.object(
            reference_exchange, "get_selection_geometries", return_value={"features": [feature]},
        ) as geometry_fetch:
            payload = get_geometry_references(
                [requested], include_polygon=True, include_info=False,
            )

        geometry_fetch.assert_called_once_with([requested])
        result = payload["results"][0]
        self.assertEqual(result["loc_id"], requested)
        self.assertEqual(result["geometry"], feature["geometry"])
        self.assertFalse(result["supersession"]["successor_included"])

    def test_geometry_availability_keeps_successor_as_notice_only(self) -> None:
        requested = "USA-CT-OLD"
        row = {
            "loc_id": requested,
            "admin_level": 2,
            "name": "Historical Connecticut county",
            "valid_to": "2022-12-31",
            "superseded_by": "USA-CT-NEW",
        }
        with mock.patch.object(
            reference_exchange, "get_selection_geometry_metadata", return_value=[row],
        ):
            payload = get_geometry_availability([requested])

        item = payload["items"][0]
        self.assertEqual(item["loc_id"], requested)
        self.assertTrue(item["has_shape"])
        self.assertEqual(item["supersession"]["successor_loc_id"], "USA-CT-NEW")
        self.assertFalse(item["supersession"]["successor_included"])

    def test_current_admin_geometry_does_not_scan_graph_for_canonicalization_or_family(self) -> None:
        metadata = [{
            "loc_id": "USA-SD-019-967600-1-023",
            "admin_level": 5,
            "name": "Butte precinct",
            "has_polygon": True,
        }]
        with (
            mock.patch.object(reference_exchange, "get_selection_geometry_metadata", return_value=metadata),
            mock.patch("mapmover.runtime.reference_graph.identity") as graph_identity,
        ):
            payload = get_geometry_references(
                ["USA-SD-019-967600-1-023"],
                include_polygon=False,
                include_info=False,
            )

        self.assertEqual(payload["available"], 1)
        self.assertEqual(payload["results"][0]["family"], "admin_local")
        graph_identity.assert_not_called()

    def test_canadian_census_candidates_offer_two_geography_choices(self) -> None:
        from mapmover.runtime import reference_identification as identification

        values = ["1209034", "3520005", "5915022"]
        candidates = []
        for year in range(2020, 2025):
            for family, loc_id in (
                ("csduid", "CAN-NS-1209-034"),
                ("census_consolidated_subdivision.code", "CAN-CCS-21-1209034::source_detail"),
            ):
                candidates.append(identification._candidate(
                    system=f"can.statcan.{year}.{family}", identifiers=values,
                    matches={value: [loc_id] for value in values},
                    method="reference_graph_exact_alias",
                ))
        candidates.append(identification._candidate(
            system="can.can_census_consolidated_subdivision_2021_source_detail.source_id",
            identifiers=values,
            matches={value: ["CAN-CCS-21-1209034::source_detail"] for value in values},
            method="reference_graph_exact_alias",
        ))
        with (
            mock.patch("mapmover.runtime.reference_exchange.list_reference_systems",
                       return_value={"ok": True, "systems": []}),
            mock.patch.object(identification, "_reference_graph_candidates", return_value=candidates),
            mock.patch.object(identification, "_identity_metadata_for_loc_ids", return_value={}),
        ):
            payload = identify_reference_system(values, country_scope="CAN")
        self.assertEqual(payload["status"], "ambiguous")
        self.assertEqual(len(payload["candidate_groups"]), 2)
        self.assertEqual(len(payload["clarification"]["questions"][0]["choices"]), 2)
        self.assertEqual(payload["candidate_groups"][0]["geo_levels"], ["admin_3"])
        self.assertEqual(payload["candidates"], [])
        self.assertEqual(payload["grouped_candidate_count"], 11)
        self.assertEqual(payload["dataset_interpretations"], [])
        question = payload["clarification"]["questions"][0]
        self.assertEqual(question["maps_to"], "expected.system")
        self.assertEqual(question["choices"][0]["value"], "can.statcan.2024.csduid")
        self.assertEqual(question["choices"][1]["value"], "can.statcan.2024.census_consolidated_subdivision.code")
        self.assertNotIn("::source_detail", str(payload["candidates"]))

    def test_matched_canadian_csd_keeps_admin_level_and_conversion_handoff(self) -> None:
        from mapmover.runtime import reference_identification as identification

        values = ["5915022"]
        candidate = identification._candidate(
            system="can.statcan.2025.csduid", identifiers=values,
            matches={"5915022": ["CAN-BC-5915-022"]},
            method="reference_graph_exact_alias",
        )
        with (
            mock.patch("mapmover.runtime.reference_exchange.list_reference_systems",
                       return_value={"ok": True, "systems": []}),
            mock.patch.object(identification, "_reference_graph_candidates", return_value=[candidate]),
            mock.patch.object(identification, "_identity_metadata_for_loc_ids", return_value={}),
            mock.patch("mapmover.runtime.reference_graph.exact_alias_system_route_available", return_value=True),
        ):
            payload = identify_reference_system(
                values, country_scope="CAN", expected={"system": "can.statcan.2025.csduid"}
            )
        self.assertEqual(payload["status"], "matched")
        self.assertEqual(payload["recommended_binding"]["geo_level"], "admin_3")
        self.assertEqual(payload["next_call"]["arguments"]["from_system"], "can.statcan.2025.csduid")
        self.assertNotIn("conversion_unavailable", [item["code"] for item in payload["warnings"]])

    def test_identify_census_tract_geoids_returns_identity_binding(self) -> None:
        payload = identify_reference_system(
            ["06073000100", "06073000201", "06073000100"],
            expected={"system": "census 2020 geoid", "geo_level": "tract", "vintage": "2020"},
            country_scope="USA",
            validation_scope="all_distinct_identifiers",
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["status"], "matched")
        self.assertEqual(payload["distinct_identifier_count"], 2)
        self.assertEqual(payload["recommended_binding"]["system"], "us_census_geoid")
        self.assertEqual(payload["recommended_binding"]["geo_level"], "admin_3")
        candidate = payload["candidates"][0]
        self.assertEqual(candidate["match_rate"], 1.0)
        self.assertNotIn("geometry_available_count", candidate)
        self.assertNotIn("geometry_bank_ids", candidate)

    def test_identify_census_geoids_does_not_scan_graph_or_geometry(self) -> None:
        with mock.patch(
                "mapmover.runtime.reference_identification._reference_graph_candidates"
            ) as graph_candidates:
            payload = identify_reference_system(
                ["06073000100", "06073000201"],
                expected={"system": "census_geoid", "geo_level": "tract", "vintage": "2020"},
                country_scope="USA",
            )

        self.assertEqual(payload["status"], "matched")
        self.assertNotIn("geometry_available_count", payload["candidates"][0])
        graph_candidates.assert_not_called()

    def test_connecticut_release_relabel_uses_admitted_reference_alias(self) -> None:
        with mock.patch.dict(
            "os.environ",
            {"GEOGRAPHY_REFERENCE_GRAPH_ROOT": "geometry/countries/USA/reference_graph"},
        ):
            clear_reference_graph_cache()
            payload = identify_reference_system(
                ["09013528100", "09110528100"],
                expected={"system": "census_geoid", "geo_level": "tract"},
                country_scope="USA",
                validation_scope="all_distinct_identifiers",
            )
        clear_reference_graph_cache()

        candidate = payload["candidates"][0]
        self.assertEqual(candidate["match_count"], 2)
        self.assertEqual(payload["recommended_binding"]["system"], "us_census_geoid")
        self.assertEqual(payload["recommended_binding"]["geo_level"], "admin_3")
        warning_codes = {item["code"] for item in payload["warnings"]}
        self.assertNotIn("identifier_geometry_coverage_incomplete", warning_codes)
        self.assertNotIn("known_supporting_crosswalk_not_admitted", warning_codes)

    def test_expected_census_system_does_not_load_graph_after_format_match(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_identification._reference_graph_candidates",
        ) as graph_candidates:
            payload = identify_reference_system(
                ["09110528100"],
                expected={"system": "census_geoid", "geo_level": "tract"},
                country_scope="USA",
            )

        graph_candidates.assert_not_called()
        self.assertEqual(payload["status"], "matched")

    def test_partial_expected_system_still_checks_reference_graph(self) -> None:
        with mock.patch(
            "mapmover.runtime.reference_identification._reference_graph_candidates",
            return_value=[],
        ) as graph_candidates:
            payload = identify_reference_system(
                ["06073000100", "not-a-census-geoid"],
                expected={"system": "census_geoid", "geo_level": "tract", "vintage": "2020"},
                country_scope="USA",
            )

        self.assertEqual(payload["status"], "partial_match")
        graph_candidates.assert_called_once_with(
            ["06073000100", "not-a-census-geoid"],
            country_scope="USA",
            reference_system="us_census_geoid",
            expected_level="admin_3",
        )

    def test_sample_identification_points_dataset_validation_to_conversion(self) -> None:
        payload = identify_reference_system(
            ["06073000100"],
            expected={"system": "census_geoid", "geo_level": "tract", "vintage": "2020"},
            country_scope="USA",
        )

        warning = next(item for item in payload["warnings"] if item["code"] == "sample_validation_only")
        self.assertIn("convert_reference", warning["message"])
        self.assertNotIn("create_conversion_job", warning["message"])
        self.assertEqual(payload["next_call"]["tool"], "convert_reference")
        self.assertEqual(payload["next_call"]["arguments"], {
            "iso3": "USA", "from_system": "us_census_geoid", "value": "06073000100",
        })
        self.assertIn("does not validate rows that were not submitted", warning["message"])
        self.assertNotIn("all_distinct_identifiers", warning["message"])

    def test_identify_five_digit_codes_reports_census_zcta_ambiguity(self) -> None:
        payload = identify_reference_system(["06037"], country_scope="USA")

        self.assertEqual(payload["status"], "ambiguous")
        self.assertIsNone(payload["recommended_binding"])
        systems = {system for group in payload["candidate_groups"] for system in group["systems"]}
        # ZCTA evidence comes from an exact graph alias, not a format-built ID.
        # Asserted as a subset: 06037 is both an LA County GEOID and a
        # Connecticut ZCTA, and those two disagreeing about the referent is what
        # makes it ambiguous. Other systems may also recognize the string, and a
        # system that agrees with one of these does not change the conflict.
        self.assertLessEqual({"us_census_geoid", "overlay_zcta"}, systems)
        self.assertEqual(payload["warnings"][-1]["code"], "ambiguous_identifier_system")
        question = payload["clarification"]["questions"][0]
        self.assertEqual(question["id"], "reference_system")
        self.assertEqual(set(question["answer_schema"]["enum"]),
                         {group["system"] for group in payload["candidate_groups"]})
        self.assertEqual({group["label"] for group in payload["candidate_groups"]},
                         {choice["label"] for choice in question["choices"]})
        self.assertEqual(payload["clarification"]["retry"]["answer_mapping"]["reference_system"], "expected.system")

    def test_identify_ambiguity_is_independent_of_geometry_catalog(self) -> None:
        payload = identify_reference_system(["06037"], country_scope="USA")

        self.assertEqual(payload["status"], "ambiguous")
        self.assertIsNone(payload["recommended_binding"])
        self.assertLessEqual(
            {"us_census_geoid", "overlay_zcta"},
            {system for group in payload["candidate_groups"] for system in group["systems"]},
        )

    def test_five_digit_county_does_not_construct_a_nonexistent_zcta(self) -> None:
        payload = identify_reference_system(["36061"], country_scope="USA")
        systems = {system for group in payload["candidate_groups"] for system in group["systems"]}

        self.assertEqual(payload["status"], "ambiguous")
        self.assertIsNone(payload["recommended_binding"])
        # No ZCTA is invented for a county code. Current legislative reference
        # systems genuinely reuse this five-digit value, so the caller must
        # confirm Census rather than receiving a silent county binding.
        self.assertNotIn("overlay_zcta", systems)
        self.assertIn("us_census_geoid", systems)

    def test_usa_county_code_choices_group_equivalent_systems_and_vintages(self) -> None:
        payload = identify_reference_system(["06037", "36061", "17031"], country_scope="USA")

        self.assertEqual(payload["status"], "ambiguous")
        self.assertIsNone(payload["recommended_binding"])
        self.assertEqual(payload["candidates"], [])
        groups = payload["candidate_groups"]
        self.assertEqual([group["label"] for group in groups], [
            "County (Census GEOID)",
            "State legislative lower district",
            "State legislative upper district",
        ])
        self.assertEqual(groups[0]["systems"], ["admin.native_id", "us_census_geoid"])
        self.assertEqual(groups[1]["source_vintages"], ["2025", "2026"])
        self.assertEqual(groups[2]["source_vintages"], ["2025", "2026"])
        self.assertIn("does not prove", groups[1]["hierarchy_warning"])
        self.assertEqual(len(payload["clarification"]["questions"][0]["choices"]), 3)

    def test_retired_usa_family_ids_fetch_canonical_graph_shapes(self) -> None:
        payload = get_geometry_references(
            ["USA-Z-10035", "USA-TRIBAL-2430"],
            include_polygon=False,
            include_info=True,
        )

        self.assertEqual(payload["available"], 2)
        postal, indigenous = payload["results"]
        self.assertEqual(postal["loc_id"], "USA-NY-061-024000-POSTAL-10035")
        self.assertEqual(postal["family"], "postal_area")
        self.assertIsNone(postal["admin_level"])
        self.assertEqual(postal["info"]["parent_id"], "")
        self.assertEqual(indigenous["loc_id"], "USA-AZ-INDIGENOUS-2430")
        self.assertEqual(indigenous["family"], "indigenous_land_or_region")
        self.assertIsNone(indigenous["admin_level"])

    def test_resolve_census_geoid_is_exact_and_shape_backed(self) -> None:
        payload = resolve_reference(from_system="census_geoid", value="06073000100")

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["resolved_loc_id"], "USA-CA-073-000100")
        self.assertEqual(payload["match_type"], "exact_identifier_crosswalk")
        self.assertTrue(payload["geometry_available"])

    def test_identifier_check_does_not_confirm_unavailable_census_vintage(self) -> None:
        payload = identify_reference_system(
            ["06073000100"],
            expected={"system": "census_geoid", "geo_level": "tract", "vintage": "2010"},
            country_scope="USA",
        )

        self.assertEqual(payload["status"], "partial_match")
        self.assertIsNone(payload["recommended_binding"])
        self.assertFalse(payload["candidates"][0]["expected_vintage_supported"])
        self.assertEqual(payload["warnings"][-1]["code"], "expected_vintage_unavailable")
        self.assertEqual(payload["clarification"]["questions"][0]["id"], "vintage")

    def test_natural_language_expected_system_gets_contract_correction(self) -> None:
        payload = identify_reference_system(
            ["02013000100"],
            expected={"system": "US Census 2020 tract data"},
            country_scope="USA",
        )

        self.assertEqual(payload["status"], "unmatched")
        self.assertEqual(payload["warnings"][-1]["code"], "unknown_expected_system")
        self.assertEqual(payload["guidance"]["action"], "ask_user_then_retry")
        self.assertNotIn("next_call", payload["guidance"])
        self.assertNotIn("list_reference_systems", payload["guidance"]["message"])

    def test_identifier_values_must_be_strings_to_preserve_leading_zeros(self) -> None:
        payload = identify_reference_system([1001, 1003], country_scope="USA")

        self.assertEqual(payload["status"], "invalid_request")
        self.assertEqual(payload["error"]["code"], "identifier_strings_required")
        self.assertTrue(payload["clarification"]["required"])
        self.assertEqual(payload["clarification"]["questions"][0]["maps_to"], "identifiers")

    def test_list_reference_systems_is_catalog_backed(self) -> None:
        payload = list_reference_systems()

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["reserve_system"], LOC_ID_SYSTEM)
        systems = {item["system"] for item in payload["systems"]}
        self.assertIn(LOC_ID_SYSTEM, systems)
        self.assertIn("us_census_geoid", systems)
        self.assertIn("overlay_zcta", systems)
        self.assertIn("overlay_nws_fire_weather_zone", systems)
        self.assertEqual(payload["detail"], "lite")
        self.assertFalse(payload["crosswalks_included"])
        self.assertEqual(payload["crosswalk_artifacts"], [])
        self.assertTrue(payload["next_call"]["arguments"]["include_crosswalks"])

    def test_country_reference_listing_returns_canonical_actionable_crosswalks(self) -> None:
        payload = list_reference_systems(country_scope="USA", include_crosswalks=True)

        self.assertEqual(payload["country_scope"], "USA")
        self.assertGreaterEqual(payload["crosswalk_count"], 38)
        self.assertTrue(payload["crosswalks"])
        self.assertTrue(all(item["country_code"] == "USA" for item in payload["crosswalks"]))
        self.assertTrue(all(item["callable"] for item in payload["crosswalks"]))
        self.assertIn("overlay_zcta", {item["system"] for item in payload["systems"]})

    def test_crosswalk_listing_reports_sparse_local_availability_without_changing_catalog_truth(self) -> None:
        catalog = {
            "crosswalks": [{
                "crosswalk_id": "can_example",
                "country_code": "CAN",
                "source_system": "postal_area",
                "target_system": "admin_2",
                "artifact_path": "geometry/countries/CAN/relationships/not_installed.parquet",
                "publication_status": "published",
                "callable": True,
            }],
            "reference_systems": [],
            "crosswalk_artifacts": [],
            "geometry_families": [],
        }
        with (
            mock.patch.object(reference_exchange, "load_geometry_catalog", return_value=catalog),
            mock.patch.object(reference_exchange, "is_cloud_mode", return_value=False),
        ):
            local = list_reference_systems(country_scope="CAN", include_crosswalks=True)
        with (
            mock.patch.object(reference_exchange, "load_geometry_catalog", return_value=catalog),
            mock.patch.object(reference_exchange, "is_cloud_mode", return_value=True),
        ):
            cloud = list_reference_systems(country_scope="CAN", include_crosswalks=True)

        self.assertEqual(local["crosswalk_count"], 1)
        self.assertEqual(local["active_data_plane_crosswalk_count"], 0)
        self.assertFalse(local["crosswalks"][0]["available_in_active_data_plane"])
        self.assertEqual(cloud["active_data_plane_crosswalk_count"], 1)
        self.assertTrue(cloud["crosswalks"][0]["available_in_active_data_plane"])

    def test_direct_official_zcta_to_tract_crosswalk_preserves_matches(self) -> None:
        payload = convert_reference(
            from_system="zip",
            value="00601",
            to_system="admin_3",
            iso3="USA",
            limit=5,
            crosswalk_id="usa_overlay_zcta_to_admin_3_census_2020_67b4fdf2",
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["from_system"], "overlay_zcta")
        self.assertEqual(payload["to_system"], "admin_3")
        self.assertTrue(payload["results"])
        self.assertTrue(all(item["crosswalk_id"] for item in payload["results"]))
        self.assertTrue(all(item["relationship_vintage"] == "census_2020" for item in payload["results"]))

    def test_resolve_zip_alias_to_loc_id_uses_crosswalk_overlap(self) -> None:
        payload = resolve_reference(
            from_system="zip",
            value="00601",
            target_admin_level="admin_2",
            limit=2,
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["normalized_input"], "USA-Z-00601")
        self.assertEqual(payload["resolved_loc_id"], "USA-PR-001")
        self.assertEqual(payload["match_type"], "crosswalk_overlap")
        self.assertGreaterEqual(payload["match_count"], 1)
        self.assertEqual(payload["matches"][0]["target"]["loc_id"], "USA-PR-001")

    def test_resolve_noaa_fire_zone_alias_to_loc_id_uses_crosswalk_overlap(self) -> None:
        payload = resolve_reference(
            from_system="nws_fire",
            value="AKZ317",
            target_admin_level="admin_2",
            limit=1,
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["normalized_input"], "USA-NWSFZ-AKZ317")
        self.assertEqual(payload["resolved_loc_id"], "USA-AK-282")
        self.assertEqual(payload["matches"][0]["source"]["family"], "overlay_nws_fire_weather_zone")

    def test_loc_id_references_returns_reverse_family_overlaps(self) -> None:
        payload = loc_id_references(
            "USA-PR-001",
            systems=["zcta"],
            target_admin_level="admin_2",
            limit_per_system=2,
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["loc_id"], "USA-PR-001")
        values = {item["value"] for item in payload["references"]}
        self.assertIn("USA-PR-001", values)
        self.assertIn("USA-Z-00601", values)

    def test_loc_id_references_exposes_accepted_legacy_geometry_aliases(self) -> None:
        payload = loc_id_references("USA-VA-059", target_admin_level="admin_2", limit_per_system=1)

        self.assertTrue(payload["ok"])
        aliases = {
            item["value"]
            for item in payload["references"]
            if item["system"] == "legacy_admin_geometry"
        }
        self.assertIn("USA-G125186-G282830", aliases)

    def test_convert_reference_composes_through_loc_id(self) -> None:
        payload = convert_reference(
            from_system="zip",
            value="00601",
            to_system="nws_fire",
            target_admin_level="admin_2",
            limit=2,
        )

        self.assertTrue(payload["ok"])
        self.assertEqual(payload["loc_id"], "USA-PR-001")
        self.assertTrue(payload["results"])
        self.assertEqual(payload["results"][0]["system"], "overlay_nws_fire_weather_zone")

    def test_convert_reference_without_target_results_is_not_success(self) -> None:
        payload = convert_reference(
            from_system="zip",
            value="10001",
            to_system="huc",
            target_admin_level="admin_2",
            limit=2,
        )

        self.assertFalse(payload["ok"])
        self.assertEqual(payload["to_system"], "huc")
        self.assertEqual(payload["results"], [])
        self.assertEqual(payload["error"]["code"], "unsupported_target_system")

    def test_unknown_crosswalk_system_returns_clean_error(self) -> None:
        payload = resolve_reference(
            from_system="huc",
            value="01080201",
            target_admin_level="admin_2",
        )

        self.assertFalse(payload["ok"])
        self.assertIn("no crosswalk artifact", payload["error"])

    def test_historical_country_resolution_is_time_scoped(self) -> None:
        in_2000 = resolve_reference(from_system="iso3166_3", value="YUG", as_of="2000")
        in_2025 = resolve_reference(from_system="historical_country", value="Yugoslavia", as_of="2025")

        self.assertEqual(in_2000["resolved_loc_id"], "HIST-YUG-FRY")
        self.assertTrue(in_2000["valid_at_requested_time"])
        self.assertFalse(in_2025["valid_at_requested_time"])
        self.assertEqual(
            {item["loc_id"] for item in in_2025["lifecycle"]["present_day_descendants"]},
            {"SRB", "MNE"},
        )
        self.assertEqual(in_2000["resolved_loc_id"], "HIST-YUG-FRY")
        self.assertFalse(in_2000["supersession"]["successor_included"])
        self.assertTrue(in_2000["supersession"]["requires_explicit_selection"])
        self.assertIn("Would you like that instead?", in_2000["supersession"]["prompt"])

    def test_cloud_mode_keeps_catalog_crosswalk_artifacts_without_local_file(self) -> None:
        artifact = {
            "status": "complete",
            "source_family": "overlay_zcta",
            "target_admin_level": "admin_2",
            "artifact_path": "geometry/countries/USA/crosswalks/measured/overlay_zcta_to_admin_2_USA.parquet",
            "row_count": 10,
            "relationship_vintage": "usa_geometry_current",
        }
        with (
            mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value={"crosswalk_artifacts": [artifact]}),
            mock.patch("mapmover.runtime.reference_exchange.is_cloud_mode", return_value=True),
        ):
            artifacts = reference_exchange._crosswalk_artifacts(
                source_family="zip",
                target_admin_level="admin_2",
                iso3="USA",
            )

        self.assertEqual(artifacts, [artifact])

    def test_crosswalk_family_alias_selects_the_underlying_artifact(self) -> None:
        artifact = {
            "status": "complete",
            "source_family": "overlay_zcta",
            "source_family_aliases": ["postal_area"],
            "target_admin_level": "admin_2",
            "artifact_path": "geometry/countries/USA/crosswalks/measured/overlay_zcta_to_admin_2_USA.parquet",
        }
        with (
            mock.patch("mapmover.runtime.reference_exchange.load_geometry_catalog", return_value={"crosswalk_artifacts": [artifact]}),
            mock.patch("mapmover.runtime.reference_exchange.is_cloud_mode", return_value=True),
        ):
            artifacts = reference_exchange._crosswalk_artifacts(
                source_family="postal_area",
                target_admin_level="admin_2",
                iso3="USA",
            )

        self.assertEqual(artifacts, [artifact])

    def test_country_first_eez_id_resolves_as_catalog_alias(self) -> None:
        entry = {
            "loc_id": "EEZ-AUS",
            "label": "Australian Exclusive Economic Zone",
            "family": "marine_eez",
            "aliases": ["AUS-EEZ"],
            "resolvable": True,
        }
        from mapmover.runtime import geometry_catalog

        with mock.patch.object(geometry_catalog, "load_geometry_catalog", return_value={"named_reference_objects": [entry]}):
            geometry_catalog._named_index.cache_clear()
            try:
                resolved = geometry_catalog.resolve_geometry_name("AUS-EEZ")
            finally:
                geometry_catalog._named_index.cache_clear()

        self.assertEqual(resolved["loc_id"], "EEZ-AUS")

    def test_listed_systems_declare_whether_they_are_actually_exchangeable(self) -> None:
        listing = list_reference_systems(include_crosswalks=True)
        systems = {row["system"]: row for row in listing["systems"]}
        connected = {str(row.get("source_system") or "") for row in listing["crosswalk_artifacts"]}

        for system in systems.values():
            self.assertIn("exchangeable", system, f"{system['system']} must declare exchangeability")

        self.assertTrue(systems[LOC_ID_SYSTEM]["exchangeable"])
        self.assertEqual(systems[LOC_ID_SYSTEM]["exchange_via"], "reserve")
        self.assertTrue(systems["us_census_geoid"]["exchangeable"])

        for name in connected:
            if name in systems:
                self.assertTrue(systems[name]["exchangeable"], f"{name} owns a crosswalk and must be exchangeable")
                self.assertEqual(systems[name]["exchange_via"], "crosswalk_artifact")

        # A family with no crosswalk and no self-resolving resolver cannot be
        # converted, so it must not be advertised as if it could be.
        for system in systems.values():
            if system.get("exchangeable"):
                continue
            self.assertNotIn(system["system"], connected)
            self.assertIsNone(system["exchange_via"])
            self.assertEqual(system["exchange_status"], "no_crosswalk_artifact")

        self.assertEqual(
            listing["exchangeable_count"] + listing["listed_only_count"],
            listing["system_count"],
        )

    def test_self_resolving_families_stay_exchangeable_without_a_crosswalk(self) -> None:
        listing = list_reference_systems(include_crosswalks=True)
        systems = {row["system"]: row for row in listing["systems"]}
        connected = {str(row.get("source_system") or "") for row in listing["crosswalk_artifacts"]}

        for name in ("water_body", "admin_boundary"):
            if name not in systems:
                continue
            self.assertNotIn(name, connected)
            self.assertTrue(systems[name]["exchangeable"])
            if systems[name]["role"] == "canonical_reference_system":
                self.assertEqual(systems[name]["exchange_via"], "canonical_crosswalk")
                self.assertGreater(systems[name]["output_crosswalk_count"], 0)
            else:
                self.assertEqual(systems[name]["exchange_via"], "self_resolving_geometry")


class ReferenceExchangeRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        app = FastAPI()
        app.include_router(geometry_router)
        self.hosted_client = TestClient(app)
        self.local_client = TestClient(app, client=("127.0.0.1", 50000))

    def test_internal_reference_routes_deny_hosted_anonymous_as_json(self) -> None:
        response = self.hosted_client.get("/api/internal/reference/systems")

        self.assertEqual(response.status_code, 401)
        self.assertEqual(response.json(), {"ok": False, "error": "Unauthorized"})

    def test_internal_reference_resolve_route_accepts_local_loopback(self) -> None:
        response = self.local_client.post(
            "/api/internal/reference/resolve",
            json={
                "from_system": "zip",
                "value": "00601",
                "target_admin_level": "admin_2",
                "limit": 1,
            },
        )

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["resolved_loc_id"], "USA-PR-001")

    def test_internal_reference_convert_route_accepts_local_loopback(self) -> None:
        response = self.local_client.post(
            "/api/internal/reference/convert",
            json={
                "from_system": "nws_fire",
                "value": "AKZ317",
                "to_system": "zcta",
                "target_admin_level": "admin_2",
                "limit": 2,
            },
        )

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["loc_id"], "USA-AK-282")

    def test_internal_compare_route_accepts_local_loopback(self) -> None:
        expected = {"ok": True, "spatial_relation": "overlaps", "left_area_share": 0.2, "right_area_share": 0.1}
        with mock.patch("mapmover.routes.geometry.compare_geographies", return_value=expected) as compare_mock:
            response = self.local_client.post(
                "/api/internal/reference/compare",
                json={"left_loc_id": "USA-Z-90001", "right_loc_id": "USA-TRIBAL-1823", "as_of": "2025"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), expected)
        compare_mock.assert_called_once_with(
            "USA-Z-90001",
            "USA-TRIBAL-1823",
            as_of="2025",
            left_as_of=None,
            right_as_of=None,
            include_successors=True,
        )


if __name__ == "__main__":
    unittest.main()
