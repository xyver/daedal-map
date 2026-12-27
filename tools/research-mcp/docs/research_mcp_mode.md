# Local Research MCP mode

For a study with known sources, pass exact `pack_id` and `source_id` pairs
to `prepare_research_corpus`. Copy its `allowed_source_ids` into each
`get_data` query. This checks the current library without saving a session.
For the question-based workflow, pass the returned `source_ids` alone to
`query_research_source_data`. Use `pack_ids` alone only for a whole pack.
Combining both boundaries in one evidence query returns `mixed_source_boundary`.

The Research MCP reads one selected `DATA_ROOT` and the `catalog.json` in that
folder. The same root can be used by Mapping and Geometry MCP. Its data tools
operate only over installed sources. `where_is_research_data` reports the
active root; `get_catalog(catalog="data")` lists installed packs and local
source IDs. `tools/list` and `get_tool_help` give the exact available tool
contracts.

Explore one installed source directly with `get_data`. To restrict a study,
bind source IDs with `ask_research_sources` and pass the full list on every
call as `allowed_source_ids` for `get_data` or `source_ids` for
`query_research_source_data`. Source selection does not persist between calls. A result's provenance
and coverage come from the installed pack metadata. Do not infer coverage
outside the returned sources or treat client model knowledge as pack evidence.

The local MCP is intended for loopback use. Program updates and pack downloads
are separate; the launcher manages the shared data folder and content
catalog.
