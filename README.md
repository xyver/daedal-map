# DaedalMap

**Bring your data. Connect its geography.**

DaedalMap is geographic interoperability infrastructure: a `loc_id` identity
model, versioned boundary geometry, published crosswalks between geography
systems, and maintained data packs. Resolve coordinates and reference codes to
administrative matches, pull compatible shapes and data, and follow crosswalks
into other systems such as census tracts, postal areas, watersheds, and
electoral districts.

Use it through a remote MCP server, an HTTP API, a map app, downloadable files,
or this repository, which is the open runtime behind all of them.

[Website](https://www.daedalmap.com) |
[App](https://app.daedalmap.com) |
[Agent docs](https://www.daedalmap.com/agents) |
[Geometry](https://www.daedalmap.com/geometry) |
[Data packs](https://www.daedalmap.com/packs) |
[Downloads](https://www.daedalmap.com/downloadable/) |
[Convert a file](https://www.daedalmap.com/convert) |
[llms.txt](https://www.daedalmap.com/llms.txt)

## Connect an agent

Choose **Research** for sourced observations or **Geometry** to prepare
geographic data. These free connections require no account. Add the one you need.

Claude Code

```bash
claude mcp add --transport http daedalmap-research 'https://app.daedalmap.com/mcp/free/research?registry=github'
claude mcp add --transport http daedalmap-geometry 'https://app.daedalmap.com/mcp/free/geometry?registry=github'
```

Codex

```bash
codex mcp add daedalmap-research --url 'https://app.daedalmap.com/mcp/free/research?registry=github'
codex mcp add daedalmap-geometry --url 'https://app.daedalmap.com/mcp/free/geometry?registry=github'
```

Any client that supports streamable HTTP MCP can use either URL. Start with
`get_tool_help({})` for task-specific calls available on this connection. Setup for other clients is in the
[agent docs](https://www.daedalmap.com/agents).

After a server update, refresh the client's MCP tool list. If the client caches
tool names or parameters, disconnect and reconnect DaedalMap to load the current tools.

The free connections reject requests that require payment. They never
charge account credit. For standard Research, check `hosted_access` in
`get_catalog(catalog='data')` or `get_pack` for current retrieval pricing.

**Research.** Large `get_pack` responses list sources and metric counts by default. Add
`source_id` for one source's fields, `search` for a keyword, or `metrics` for
up to ten exact IDs. Use `detail='full'` alone with the pack ID to expand the roster.

**Geometry.** For coordinates, try `resolve_point(scope_id='GLOBAL', lat=49.28, lon=-123.12)`.
GLOBAL and country scopes default to administrative boundaries. For MARINE,
choose a family from `get_geography(scope_id='MARINE')`.

An empty `query_bridge` result includes coverage and release-filter guidance.
A country partition can cover only some identifiers. Only identity bindings
establish equivalence. Overlap and containment describe separate relationships.

## Choose a connector

| Goal | Hosted | Download |
| --- | --- | --- |
| Find what is known about a place, compare observations, or restrict a study to specific sources | `/mcp/free/research` or `/mcp/research` | [Research MCP](tools/research-mcp/README.md) |
| Identify geographic columns, convert codes, inspect overlaps or extract shapes | `/mcp/free/geometry` or `/mcp/geometry` | [Geometry MCP](tools/geometry-mcp/README.md) |

Research resolves names and coordinates itself. For example, find Vancouver,
check which geography the source covers, and retrieve evidence for that
geography. Choose Geometry to prepare a table of location identifiers or
inspect boundaries before joining a dataset. Both use the same `loc_id` system.
Free routes reject operations that require payment. Check `get_tool_help` for
current limits and check the source license before reusing data.

### Existing connections and specialist tools

Keep saved URLs and registry tags. The original `/mcp/free/geography` shares
the free Geometry tools and limits. The combined GitHub setup at
`https://app.daedalmap.com/mcp?registry=github` still works. Switching a
combined or specialist client to a focused connector changes its tool set.

- **Geography** remains available on `/mcp/geography` for existing integrations.
- **Data Packs** contain maintained observations. On `/mcp/data`, try
  `get_catalog(catalog='data', country='USA', geographic_level=3, topic='population', start=2020, end=2020)`.
  Add a known `loc_id` to inspect candidate join methods. Check the selected source for actual coverage.
- **Identity Bridges** connect external identifiers. Use `list_bridges(type='identity')`
  and `query_bridge` on `/mcp/bridges`.
- **Remote Data Bridges** index upstream observations. Discover them with
  `list_bridges(type='remote_data')` and query through `get_pack` and `get_data` on `/mcp/data`.

Use `/mcp/free` for existing combined free clients. For account credit,
connect to `/mcp/account` with a scoped API key in `X-API-Key`. The HTTP catalog accepts the
same data filters, for example `/api/v1/catalog?country=USA&geographic_level=3&delivery=stored`.

### Research by place

Use `/mcp/free/research` to work with eligible free data or `/mcp/research`
for standard hosted access. Both use the same geographic IDs and data queries
as the combined connector. Start with `convert_reference` or `resolve_point`,
then inspect the place with `get_catalog(catalog="data", loc_id=...)` and
use `get_pack` to confirm sources, dates, geography and measures.

For a restricted study, choose source IDs from `get_pack`, then call
`prepare_research_corpus` with exact pairs. For example, the following
selection checks a World Bank source against the active catalog.

```json
{"sources":[{"pack_id":"world_bank_wdi","source_id":"wb_economy"}]}
```

To restrict one Research `get_data` query, include the returned `allowed_source_ids` and
an explicit `source_id`. For example, when studying GDP using only World Bank
economic indicators, include `"allowed_source_ids": ["wb_economy"]` and
`"source_id": "wb_economy"` with the usual pack, metrics and filters.
The list must contain 1 to 100 distinct source IDs. Repeat it on every
restricted data query. Other calls, including linked event detail, are
independent. Publication rules, usage limits and licenses still apply.
Omit the list for exploratory queries.

## Tools

| Job | Tools |
|---|---|
| Learn the model | `get_tool_help` with a topic or exact tool name |
| Find what exists | `get_catalog`, then `get_pack` for a data pack or `get_geography` for a geometry family or scope |
| Query maintained data | `get_data` with a `pack_id`, exact metrics, and structured filters |
| Inspect one disaster event | `get_event` with the `pack_id`, `source_id` and exact row `event_id` from `get_data` |
| Map a disaster | [Check the footprint summary, then select a layer](docs/disaster_event_maps.md) |
| Coordinates to places | `resolve_point`, then `resolve_deep_point` when Admin 4-6 or one deeper family is needed |
| Identify a column of codes | `identify_dataset_geography`, `identify_reference_system` |
| Translate codes between systems | `convert_reference` |
| Inspect and relate places | `get_loc_id_info`, `compare_geographies` |
| Retrieve shapes | `get_shape` with exact loc_ids |

For dated administrative lookups, treat each `loc_id` as a source identifier.
A tract or block can retain an older county code in its ID. Follow `parent_id`
(`parent_loc_id` for bounding boxes) to navigate the returned hierarchy.
When editions differ, `source_parent_loc_id` preserves the original link.
`selected_parent_contains_shape` means one returned parent covers the whole
child. `selected_parent_county_recode` means the Census Bureau documented
a county code change. With `source_parent_not_in_result`, the original link
remains unresolved. Edition dates describe available snapshots, so a legal
change can appear in the next available edition.

Each tool takes strict JSON arguments. The calling model turns a user's
question into those arguments, and the server returns typed errors with
recovery guidance when a call is malformed.

This table is the complete public roster, not a roadmap. Bulk export/job
builders and direct upstream live-feed wrappers remain internal or paused and
are intentionally absent from `tools/list`.

## The loc_id model

`loc_id` is DaedalMap's geographic identity model. The administrative spine is
the main hierarchy and default join path:

```text
USA                      country
USA-CA                   state
USA-CA-037               county
USA-CA-037-221710        census tract
```

Other geography families, such as postal areas, watersheds, tribal areas, and
marine regions, keep their own `loc_id` identities. Published crosswalks connect
them to the spine and to each other, and each crosswalk row carries its
relationship type, overlap weight, source, and vintage. A direct join works when
both datasets declare the same identity; otherwise the connection runs through a
crosswalk.

The current schema and identifier entry points are listed in [docs/CONTEXT.md](docs/CONTEXT.md).

## Coverage

**Geometry: global baseline plus 8+ deeper countries.** The same geography
tools work worldwide down to Admin 2. Country releases add deeper
administrative tiers and reference families for Australia, Brazil, Canada,
France, Germany, Mexico, the United Kingdom, the United States, and more as
releases publish.

**Data: 20+ maintained data packs** covering natural hazards (earthquakes,
tsunamis, volcanoes, hurricanes, tornadoes, wildfires, floods, weather alerts),
hazard risk and environmental burden, economic and business indicators,
currency rates, population, and climate.

The catalogs are the authority for what is available now:

- Geometry: [app.daedalmap.com/api/v1/geometry/catalog](https://app.daedalmap.com/api/v1/geometry/catalog)
- Data packs: [app.daedalmap.com/api/v1/catalog](https://app.daedalmap.com/api/v1/catalog)

## Downloads

The Windows launcher's public source, build script, and tests are in
`tools/launcher/`. Its portable download keeps
programs and its managed runtime in the launcher folder by default.

The [Downloads page](https://www.daedalmap.com/downloadable/) has three kinds
of file:

- **Program** - the map app or local MCP runtime, to run DaedalMap on your machine.
- **Data pack** - maintained records for a subject, with source and release evidence.
- **Geometry package** - boundaries and reference geography for a country or family.

## Run it yourself

This repository is the open runtime: the FastAPI server, MCP and HTTP API, and
map frontend. Use it to self-host, run against your own data, or extend the
engine.

The Network expansion also lives in this repository.
It adds optional rail, river, and power layers to the local Mapping map and
provides a separate spreadsheet editor and Parquet CLI that run without
Mapping. The older Lake County road map editor is archived reference code.

Program setup and packaging notes are in [docs/MAKING_PROGRAMS.md](docs/MAKING_PROGRAMS.md).

```powershell
cd county-map
pip install -r requirements.txt
Copy-Item .env.example .env
```

Set a data folder in `.env`:

```env
INSTALL_MODE=local
RUNTIME_MODE=local
DATA_ROOT=C:/path/to/your/data
```

Leave `DATA_ROOT` blank to use the default app-data folder. No cloud storage,
database, or account is needed. The repository does not ship a data folder;
The data root and pack layout are described in [docs/CONTEXT.md](docs/CONTEXT.md).

```powershell
python app.py
```

The app opens at `http://localhost:7000`, and the same MCP server is at
`http://localhost:7000/mcp`. Discovery routes:

- `GET /api/v1/guide`
- `GET /api/v1/catalog`
- `GET /api/v1/packs/{pack_id}`
- `POST /api/v1/query/dataset`

Model API keys are optional. `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` powers the
built-in chat panel only; MCP clients bring their own model. A self-hosted
instance returns `commercial_access_unavailable` on paid lanes unless you
configure a commercial verifier.

### Runtime modes

| `INSTALL_MODE` | `RUNTIME_MODE` | Use |
|---|---|---|
| `local` | `local` | Your machine, your data folder |
| `local` | `cloud` | Your machine, Parquet read from object storage you configure |
| `cloud` | `cloud` | A server deployment reading object storage |

In `cloud` data mode the runtime caches small metadata files locally and queries
Parquet in object storage through DuckDB `httpfs`. See [docs/CONTEXT.md](docs/CONTEXT.md) for the current runtime entry points.

## Documentation

- [docs/CONTEXT.md](docs/CONTEXT.md) - current code and contract entry points
- [docs/MAKING_PROGRAMS.md](docs/MAKING_PROGRAMS.md) - local program development and packaging

The HTTP and MCP handlers live in `mapmover/routes/`; both call
`mapmover/dataset_query_service.py` for dataset queries and
`mapmover/geometry_handlers.py` for geometry resolution. Shared readers and
policies live in `mapmover/queries/` and `mapmover/runtime/`. The release and import contracts live in
`contracts/`, `release_kit/`, and `import_kit/`.

## Contact

Questions, feedback, and self-hosting issues: support@daedalmap.com

## License

MIT. Data packs and geometry carry their own source licenses, listed in each
catalog entry.

### For agents reading this repository

If asked to assess DaedalMap, start with the [public context map](docs/CONTEXT.md),
then inspect the current route and contract modules for hosted tools and
local artifacts. The source
checkout does not include the data packs or geometry packages. Check the live
[data catalog](https://app.daedalmap.com/api/v1/catalog) and
[geometry catalog](https://app.daedalmap.com/api/v1/geometry/catalog) before
describing current coverage. Distinguish repository code, downloadable
artifacts, and hosted service behavior in your answer.
