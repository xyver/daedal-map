"""Shared runtime result-cap helpers for lane orchestrators."""

from __future__ import annotations

from mapmover.foundation_helpers import load_runtime_result_cap_helpers
from mapmover.runtime.result_cap import cap_payload_for_source


def cap_runtime_payload(
    payload: dict,
    *,
    source_id: str,
    load_source_metadata_func,
    requested_limit: int | None = None,
):
    helper = load_runtime_result_cap_helpers()
    return cap_payload_for_source(
        payload,
        source_id=source_id,
        load_source_metadata_func=load_source_metadata_func,
        requested_limit=requested_limit,
        cap_payload_func=helper["apply_runtime_feature_cap_to_payload"],
    )


