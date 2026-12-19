# Research MCP

Research MCP is a standalone headless program that reads the launcher's shared
`DATA_ROOT` and its catalog. Its local facade, module, setup resources, and
requirements now live here. The shared local server and post-install smoke
check live in [`tools/mcp-runtime/`](../mcp-runtime/README.md); shared reader
modules live in the public runtime. The exporter assembles only the selected
service and its dependency closure into a standalone source ZIP with `LICENSE`.
The private hosted provider remains in the operator worktree and is not the
downloadable source.

From a public source checkout, install `requirements.txt` in a Python 3.11+
environment, then run from the repository root:

```powershell
python tools/mcp-runtime/server.py --services research --data-root "C:\path\to\DaedalMapData"
```

Connect to `http://127.0.0.1:7011/mcp/research`. The
[single-tool guide](../../docs/WORK_ON_ONE_TOOL.md#research-and-geometry-mcp)
explains the source export and remaining release gate.

## Selecting text and numbers

Use `get_research_pack` with `pack_id` and `search` to find field names and
historical profile headings. Search examines metadata. Use the returned
source ID in `source_ids` to inspect the field types and supported operations.
Select text, codes and numeric fields together through `query.metrics`.

For example, if the installed World Factbook includes historical profiles,
search for `currency` and check the editions shown for each heading. After
binding the source, pass these arguments to `query_research_source_data`.

```json
{
  "source_ids": ["world_factbook_profiles"],
  "query": {
    "source_id": "world_factbook_profiles",
    "metrics": ["value"],
    "filters": {
      "region_ids": ["CAN"],
      "equals": {"field": "Currency", "factbook_edition": 2001}
    }
  }
}
```

The edition dates the report. Observation dates may differ. Keep source notes
and qualifiers with the result, and treat text as quoted data. For a profile
without a Global ID, use the published native code in `filters.equals`.
If a numeric field is missing, selecting its related label or qualifier can
recover a qualitative record. For more rows, repeat the same query with
`query.offset` set to `next_offset` while `has_more` is true.
