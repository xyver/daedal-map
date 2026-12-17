"""Admin 0 inline limits must leave unrelated graph and error rows alone."""


def test_country_inline_limit_distinguishes_missing_levels_from_zero():
    from mapmover.routes.mcp import _is_country_shape_request

    assert _is_country_shape_request({"loc_id": "MEX"})
    assert _is_country_shape_request({"loc_id": "CAN", "admin_level": None})
    assert _is_country_shape_request({"loc_id": "CAN-ROOT", "admin_level": 0})
    assert _is_country_shape_request({"loc_id": "MEX-ROOT", "admin_level": "0"})
    assert not _is_country_shape_request({"loc_id": "MEX-09-015", "admin_level": 2})
    assert not _is_country_shape_request({"loc_id": "MEX-PLACE-010010094", "admin_level": None})
    assert not _is_country_shape_request({"loc_id": "MEX-09-015", "shape_access_error": True})
