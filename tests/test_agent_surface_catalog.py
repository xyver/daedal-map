import unittest

from contracts import agent_surface


def _pack(pack_id, *, pricing="free", surfaces=("api", "mcp"), alias=None):
    policy = {"pricing": pricing, "query_profile": "standard_data"}
    if alias:
        policy["registry_search_alias"] = alias
    return {
        "pack_id": pack_id,
        "pack_name": f"Label {pack_id}",
        "description": f"Description for {pack_id}",
        "catalog_surfaces": list(surfaces),
        "product_policy": policy,
    }


class AgentSurfaceCatalogTests(unittest.TestCase):
    def setUp(self):
        self.previous_provider = agent_surface._PACK_PROVIDER

    def tearDown(self):
        agent_surface.set_pack_provider(self.previous_provider)

    def test_no_provider_or_empty_provider_has_no_code_roster_fallback(self):
        agent_surface.set_pack_provider(None)
        self.assertEqual(agent_surface.current_pack_ids(), ())
        self.assertEqual(agent_surface.facade_pack_ids(), ())
        self.assertEqual(agent_surface.pack_count(), 0)
        self.assertEqual(agent_surface.free_pack_csv(), "")
        self.assertEqual(agent_surface.paid_pack_csv(), "")
        self.assertIn("/mcp/{pack_id}", agent_surface.render_site_llms_full())

        agent_surface.set_pack_provider(lambda: [])
        self.assertEqual(agent_surface.current_pack_ids(), ())
        self.assertEqual(agent_surface.facade_pack_ids(), ())

    def test_pack_lists_and_labels_come_from_catalog_records_and_product_policy(self):
        records = [
            _pack("free_alpha", alias="alpha-search"),
            _pack("paid_beta", pricing="paid"),
            _pack("api_only", surfaces=("api",)),
            {"pack_id": "malformed", "pack_name": "Malformed", "product_policy": {"pricing": "unknown"}},
        ]
        agent_surface.set_pack_provider(lambda: records)

        self.assertEqual(agent_surface.current_pack_ids(), ("free_alpha", "paid_beta", "api_only", "malformed"))
        self.assertEqual(agent_surface.facade_pack_ids(), ("free_alpha", "paid_beta"))
        self.assertEqual(agent_surface.free_pack_ids(), ("free_alpha", "api_only"))
        self.assertEqual(agent_surface.paid_pack_ids(), ("paid_beta",))
        self.assertEqual(agent_surface.free_pack_display_csv(), "Label free_alpha, Label api_only")
        self.assertEqual(agent_surface.paid_pack_display_csv(), "Label paid_beta")
        self.assertIn("alpha-search", agent_surface.facade_link_bullets("https://app.example"))
        self.assertIn("com.daedalmap/free_alpha", agent_surface.facade_server_json_lines("https://app.example"))

    def test_provider_is_rechecked_for_catalog_refresh_and_deduplicates_ids(self):
        published = [_pack("first")]
        agent_surface.set_pack_provider(lambda: published)
        self.assertEqual(agent_surface.current_pack_ids(), ("first",))

        published[:] = [_pack("second"), _pack("second", pricing="paid"), None]
        self.assertEqual(agent_surface.current_pack_ids(), ("second",))
        self.assertEqual(agent_surface.free_pack_ids(), ("second",))
        self.assertEqual(agent_surface.paid_pack_ids(), ())

    def test_machine_descriptions_use_catalog_backed_roster_without_pack_examples(self):
        agent_surface.set_pack_provider(lambda: [_pack("catalog_only")])
        full = agent_surface.render_site_llms_full()
        description = agent_surface.agent_ai_plugin_description_for_model(
            app_origin="https://app.example", docs_origin="https://www.example", include_examples=True,
        )
        self.assertIn("catalog_only", full)
        self.assertIn("currently published data packs", description)
        for stale in ("earthquakes", "tornadoes", "UN SDG", "World Factbook"):
            self.assertNotIn(stale, description)


if __name__ == "__main__":
    unittest.main()
