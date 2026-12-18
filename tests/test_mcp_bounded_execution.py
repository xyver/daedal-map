"""Read budgets, ordered batch identities, and caller-controlled timeout recovery."""
import asyncio
import json
from types import SimpleNamespace
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mapmover import mcp_execution as execution
from mapmover.queries import points
from mapmover.routes import mcp
from mapmover.runtime import reference_exchange as exchange


def test_projected_shape_reads_skip_unrelated_groups_and_chunk(tmp_path):
    bank = tmp_path / "marine.parquet"
    pq.write_table(pa.table({
        "loc_id": ["A", "B", "C", "D", "E", "F"],
        "name": list("abcdef"), "geometry": [b"shape"] * 6,
    }), bank, row_group_size=2)
    metadata = pq.ParquetFile(bank).metadata
    budget = max(metadata.row_group(i).total_byte_size for i in range(3))
    with patch.object(execution, "record_mcp_artifact_io") as io:
        rows = points._family_shape_rows(bank, ["F", "A", "A"], ("loc_id", "name", "geometry"),
                                         max_decoded_bytes=budget, chunked=True)
    assert rows == [("A", "a", b"shape"), ("F", "f", b"shape")]
    assert [c.args for c in io.call_args_list] == [("family_shape_row_groups", 1)] * 2
    assert points._family_shape_rows(bank, ["A", "F"], ("loc_id", "name", "geometry"),
                                     max_decoded_bytes=budget) is None


def test_loc_id_batch_verifies_only_pending_and_preserves_order():
    values = ["BRA", "BAD", "BRA", "CAN", "USA"]
    rows = [{"ok": True, "loc_id": v, "status": "canonical" if v == "BRA" else "unchanged"}
            for v in values]
    rows[4] = {"ok": False, "requested_loc_id": "USA", "error": {"code": "ambiguous"}}
    with (patch.object(exchange, "resolve_loc_id_inputs", return_value=rows) as read,
          patch.object(exchange, "verify_loc_ids", return_value={"CAN"}) as verify,
          patch.object(exchange, "resolve_loc_id_input", side_effect=AssertionError)):
        result = exchange.resolve_references_batch([
            {"from_system": "loc_id", "iso3": "GLOBAL", "value": v} for v in values
        ])
    read.assert_called_once_with(values)
    verify.assert_called_once_with(["BAD", "CAN"])
    assert [r["input"] for r in result] == values
    assert [r["resolved_loc_id"] for r in result] == ["BRA", None, "BRA", "CAN", None]
    assert result[1]["error"]["code"] == "loc_id_not_found"
    assert result[-1]["error"]["code"] == "ambiguous"


@pytest.mark.parametrize("busy", [False, True])
def test_execution_error_is_one_call_with_optional_guidance(busy):
    calls = []

    @mcp._guard_mcp_execution("convert_reference")
    async def fail(request, arguments, rpc_request_id):
        calls.append(arguments)
        if busy:
            raise execution.MCPExecutionCapacityError("busy")
        exc = execution.MCPExecutionTimeoutError("timeout", timeout_seconds=30)
        exc.diagnostics = {"execution_stage": "conversion_labels", "execution_selected_files": 2}
        raise exc

    request = SimpleNamespace(state=SimpleNamespace())
    with patch.object(mcp, "_log_mcp_tool_usage_event") as log:
        response = asyncio.run(fail(request, {"items": [{}, {}]}, 1))
    result = json.loads(response.body)["result"]
    payload = result["structuredContent"]
    assert result["isError"] and len(calls) == 1
    assert "execution_stage" not in str(payload)
    if busy:
        assert "did not start" in payload["error"]["message"]
        assert payload["guidance"]["action"] == "wait_then_retry"
    else:
        assert "30-second" in payload["error"]["message"]
        assert payload["guidance"]["action"] == "reduce_batch_size"
        assert log.call_args.kwargs["metadata"]["execution_stage"] == "conversion_labels"


def test_timeout_carries_only_bounded_server_diagnostics():
    import threading

    release = threading.Event()

    def worker():
        execution.mark_mcp_stage("conversion_lookup")
        execution.record_mcp_file("private-file")
        execution.record_mcp_file("private-file")
        release.wait(2)

    try:
        with pytest.raises(execution.MCPExecutionTimeoutError) as caught:
            asyncio.run(execution.run_mcp_blocking("convert_reference", worker, timeout_seconds=0.1))
        info = caught.value.diagnostics
        assert info["execution_stage"] == "conversion_lookup"
        assert info["execution_selected_files"] == 1
        assert "private-file" not in str(info)
    finally:
        release.set()
