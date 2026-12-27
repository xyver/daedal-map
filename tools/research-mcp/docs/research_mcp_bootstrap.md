# Research MCP bootstrap

For a study with known sources, pass exact `pack_id` and `source_id` pairs
to `prepare_research_corpus`. Copy its `allowed_source_ids` into each
`get_data` query. This checks the current library without saving a session.
For the question-based workflow, pass the returned `source_ids` alone to
`query_research_source_data`. Use `pack_ids` alone only for a whole pack.
Combining both boundaries in one evidence query returns `mixed_source_boundary`.

Call `where_is_research_data` to identify the installed data source, then
`get_catalog` with `{"catalog":"data"}` to see available packs and local
source IDs. Call `how_research_mcp_works` for the workflow, then find
relevant packs with `search_research_sources` or
`resolve_research_corpus_intent`. For an exploratory query, inspect
`get_research_pack` and call `get_data` with one installed pack and source.

For a restricted study, use
`ask_research_sources` to bind the selected pack and source IDs. Read their
contracts with `get_research_pack`, then call `query_research_source_data`
using the returned IDs, metrics, filters, and time shape. Resolve human place
names with `resolve_research_geography` before using region filters.

The client model interprets the question and presents the answer. The local
server returns source-bound data and explicit errors. An empty catalog has no
evidence sources until a pack is installed.

The catalog is only a directory. `ask_research_sources` establishes the active
source boundary for a question; `query_research_source_data` must receive the
full returned `source_ids` list and choose one `query.source_id` inside it.
Call `get_tool_help` with an exact tool name whenever a schema or refusal is
unclear. The published 1.0.2 download predates `get_catalog`; this sequence
applies to current source and to the next packaged local release.

For comparable U.S. census tract groups, call `compare_tracts` with a county
or tract loc_id and two boundary years from 2000, 2010, and 2020. The tool
reads the installed USA tract relationship tables. Its default keeps every
positive-land link. Optional `min_share` from 0 to 1 explores the effect of
dropping small overlaps. Land shares cannot allocate observations.
