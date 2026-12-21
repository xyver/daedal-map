# DaedalMap public runtime guide

[xyver/daedal-map](https://github.com/xyver/daedal-map) uses `main`. This
checkout contains the app, HTTP and MCP interfaces, shared readers, import
and release kits, and desktop program source. Start with the [README](../README.md)
for setup and [agent documentation](https://www.daedalmap.com/agents) for
hosted connections. The [free plugin](../plugins/daedalmap-free/) contains
client connection metadata. The MCP route owns the hosted tool interface.

## Hosted request limits and worker isolation

The [admission middleware](../mapmover/mcp_admission.py) handles GET and
HEAD separately from MCP tool POSTs. JSON discovery is available on GET.
An explicit event-stream GET without an application/json alternative gets
405 with Allow POST because this server has no notification stream. Do not
reconnect on 405. Use POST for initialization, tool discovery and execution.

Limits below are process-local defaults. A 429 means a request budget has
been reached. A 503 can indicate occupied workers. Honor Retry-After.
An abandoned request keeps its worker until the underlying operation ends.

| Setting | Default | Applies to |
| --- | ---: | --- |
| MCP_METADATA_PER_IP_PER_MINUTE | 120 | All metadata facades combined per client IP |
| MCP_METADATA_BURST_REQUESTS | 100 | Metadata per 10 seconds across clients |
| MCP_METADATA_REQUESTS_PER_MINUTE | 600 | Metadata per minute across clients |
| MCP_METADATA_MAX_CONCURRENCY | 4 | Concurrent metadata requests |
| MAP_READ_ANON_PER_MINUTE | 24 | Anonymous GeoJSON reads per IP |
| MAP_READ_AUTH_PER_MINUTE | 60 | GeoJSON reads per verified caller |
| MAP_UNFILTERED_BURST | 2 | Anonymous GeoJSON reads per IP per 10 seconds without year or both start and end |
| MAP_READ_WORKERS | 2 | Concurrent hosted GeoJSON reads and encoding |
| MAP_READ_PENDING | 4 | Additional queued map reads |

Existing surface and account limits still apply. The [map pool](../mapmover/map_workers.py)
is separate from the [MCP worker pool](../mapmover/mcp_execution.py).
Keep synchronous database, storage and encoding work off the event loop.
Direct local installs use the default thread pool for map reads. See
[concurrency checks](../tests/test_map_workers.py) and
[admission tests](../tests/test_mcp_admission.py).

## MCP fairness and ChatGPT

The [scheduler](../mapmover/mcp_fairness.py) reads optional
[OpenAI tool metadata](https://developers.openai.com/apps-sdk/reference/)
from params._meta. It derives separate keyed hashes for openai/subject
and openai/session. Raw identifiers do not enter the usage ledger. An API
credential takes precedence in the queue. Without a subject, the fallback
is a signed anonymous cookie or the client IP. The latter can group
multiple people. Subject and conversation hints are unverified. Never
use them as account IDs, proof of origin, permissions or spending authority.

Set MCP_FAIRNESS_SECRET consistently across replicas to keep aggregate
counts comparable. Otherwise the key comes from ANON_SESSION_SECRET, or
an ephemeral process secret when neither is configured. A restart with
an ephemeral key or a key rotation splits the time series. Limits and
queues are per process, even when hashes match across replicas.

| Setting | Default | Applies to |
| --- | ---: | --- |
| MCP_USER_CONCURRENCY | 4 | Outstanding calls per caller, including queued calls |
| MCP_CONVERSATION_CONCURRENCY | 2 | Outstanding calls per conversation within a caller |
| MCP_USER_PER_MINUTE | 60 | Additional caller ceiling across tools |
| MCP_FAIR_QUEUE_SIZE | 128 | Waiting tool requests |
| MCP_FAIR_WAIT_MS | 15000 | Maximum queue wait before a retryable 503 |
| MCP_MAX_BODY_READERS | 128 | Concurrent bounded request reads |
| MCP_ADMISSION_BURST_REQUESTS | 120 | Shared request budget over 10 seconds |
| MCP_ADMISSION_REQUESTS_PER_MINUTE | 300 | Shared budget across callers |
| MCP_ADMISSION_MAX_CONCURRENCY | 8 | Concurrent requests after admission |
| MCP_DISCOVERY_CONCURRENCY | 2 | Concurrent catalog, pack, geography, help and bridge discovery calls |
| MCP_DISCOVERY_WORKERS | 2 | Dedicated synchronous discovery workers |
| MCP_EXECUTION_MAX_WORKERS | 2 | Synchronous execution workers |

The queue rotates by caller and preserves arrival order within a caller.
Two admission slots are reserved from heavy traffic for discovery by default.
The free surface default remains 30 calls per minute. Stricter operator,
account, IP safety and per-tool limits still apply. A burst of 100 callers
can queue behind one IP if subjects are supplied and budgets are available.
Slow requests can still hit the queue deadline. Retry using Retry-After.
See [fairness tests](../tests/test_mcp_fairness.py) for the shared-IP,
single-caller, worker isolation, queue cleanup and fallback cases.

## Trace a request

1. Start at [app.py](../app.py). Follow the [MCP route](../mapmover/routes/mcp.py),
   [HTTP query route](../mapmover/routes/api_query.py) or [geometry route](../mapmover/routes/geometry.py).
   Keep authentication, endpoint limits and tool admission at the interface.
   [Resource policy](../mapmover/resource_policy.py) distinguishes hosted and
   local execution.
2. Check [catalog loading](../mapmover/data_loading.py), [catalog contracts](../contracts/)
   and [discovery](../mapmover/runtime/catalog_directory.py). Select the
   catalog for the requested surface. Keep published and work-in-progress
   data separate, and distinguish installed files from cloud artifacts.
3. Follow the reader in the table below. Use [artifact resolution](../mapmover/runtime/published_artifacts.py)
   and the selected manifest for release files. Keep metadata reads small.
   Open shape geometry when the operation needs it.
4. Check the result in the consuming interface. Map interaction belongs in
   [frontend assets](../static/) and [templates](../templates/). Reuse the
   shared readers for the map, API and MCP. Look for regressions in
   [tests](../tests/) and the relevant program folder.

## Find a capability

| User question | Interface | Source |
| --- | --- | --- |
| Which place, boundary edition or shape applies? | Geography tools such as `resolve_point`, `get_geography` and `get_shape` | [Geometry catalog](../mapmover/runtime/geometry_catalog.py), [point lookup](../mapmover/runtime/point_lookup_service.py), [Global and country crosswalks](../mapmover/runtime/global_country_crosswalk.py) |
| What observations or events are stored for a place? | `get_catalog`, `get_pack`, `get_data`, `get_event` | [Dataset queries](../mapmover/dataset_query_service.py), [event results](../mapmover/runtime/event_payload_service.py) |
| Which Wikidata or Overture ID corresponds to this place? | Identity Bridges via `list_bridges`, `convert_reference` and `query_bridge` | [Bridge lookups](../mapmover/runtime/bridge_mcp.py), [reference handling](../mapmover/runtime/geography_reference.py) |
| Which external data apply here? | Index Bridges via `list_bridges` with type `remote_data`, then `get_pack` and `get_data` | [NASA POWER](../mapmover/runtime/nasa_power.py), [ERA5](../mapmover/runtime/gdex.py), [index discovery](../mapmover/runtime/index_catalog.py), [currency, building files and CMIP6](../mapmover/runtime/place_indexes.py) |

For identity results, preserve the requested ID and distinguish a verified
alias from a partial overlap. For data, inspect the source, measurement,
time grain, units and provenance. Keep text values as text. When a result
is truncated, use the returned `next_offset` with the same selection.
Use `query_mode` to tell what happened on this call. With `remote_fetch`,
read `rows`, units and coverage. With `remote_handoff`, no observations
were retrieved. Follow `guidance` and `next_step` to finish at the provider.

| Temperature question | Source and metric | Time and result |
| --- | --- | --- |
| Historical monthly or annual | NASA POWER `nasa_power_meteorology_monthly`, `T2M` (°C) | Use YYYY-MM or YYYY. Set `filters.time.granularity` to `yearly` for an annual value. |
| Monthly reanalysis | ERA5 `gdex_era5_monthly_2t`, `air_temperature_2m_c` (°C) | A year returns monthly rows. The US boundary defaults to 2026 independently of observation time. |
| Future projection | CMIP6 `cmip6`, `tas` (K) | One YYYY-MM and scenario per call. Read the paired cells from the external Zarr store and subtract 273.15 for °C. |

For direct climate results check `provenance.cells_by_place`. A
`single_grid_cell` warning means the provider cannot distinguish locations
within that cell. Full valid area coverage does not imply local detail.

- NASA POWER supplies request URLs in `next_step.plan.requests`. For ERA5
  use the GDEX files in `next_step.files` or the linked source for unsupported
  periods. Apply the supplied crosswalk weights for place-level means.
  To try direct retrieval, narrow the place, period or metrics. A smaller
  page size leaves the upstream work unchanged.
- GlobalBuildingAtlas always hands off to Hugging Face. Check
  `next_step.total_transfer_bytes` before downloading. The default page
  lists up to five candidate GeoJSON files in `next_step.items`. Use each
  file's `url` and follow `next_step.instructions` to filter locally.
  The index covers the ODbL subset. An empty selection leaves coverage unknown.
  Reproducing the exact selection requires separate Global Full access.
  For your own analysis, check the tile bounds against your chosen boundary
  and record which boundary you used.

## Comparing selected years

For annual sources with a filterable integer `year` column, pass
`"equals": {"year": [1960, 1970, 1980]}` inside `filters`. The first and
last selected years bound the request when `time` is omitted. An explicit
time range further restricts the selection. Keep `time.value` scalar.
Missing observations can leave gaps, so check the returned place-year pairs.
On a capacity response, respect `retry_after` and retry with fewer parallel calls.

## Desktop programs and downloads

**Show a result on the map** using [Mapping in Explore](../tools/mapping/README.md#show-a-result-in-mapping).
For unpublished data, start with [local files and the selected library](../tools/launcher/README.md#local-files).
Use [Mapping MCP](../tools/mapping/README.md#desktop-map-controls) for the
focused tab or [the CLI](../tools/mapping/README.md#local-cli) for a new view.

- [Launcher](../tools/launcher/README.md) manages [installs and updates](../tools/launcher/README.md#install-data-from-the-catalog)
  and optional [AI Chat](../tools/launcher/README.md#ai-chat). [Provider adapters](../tools/launcher/agent_chat.py)
  connect existing Codex or Claude CLIs to local services. The AI provider
  can receive prompts and results. Mapping works independently.
- [Mapping](../tools/mapping/README.md) uses the app runtime and
  [local map controls](../mapmover/routes/local_mapping.py). Test layer
  visibility, raster alignment, popups and timeline timestamps. [Network](../tools/network/README.md)
  also has a standalone workflow.
- [Geometry MCP](../tools/geometry-mcp/README.md) and [Research MCP](../tools/research-mcp/README.md)
  share a [local server](../tools/mcp-runtime/server.py). Check the selected
  data root, installed sources and service availability before debugging a query.
  The [Historical Version Generator](../tools/historical-version-generator/README.md)
  is a separate program.
- The [install catalog](../mapmover/runtime/install_catalog.py) supplies
  eligible Full releases at `/api/v1/catalog/install`. Trace the
  [Launcher catalog reader](../tools/launcher/launcher_live_catalog.py)
  and [file installer](../tools/launcher/full_pack_install.py) for build
  selection, verification and upgrades. Hosted queries and local downloads
  have separate access rules. Program updates use the software registry.

See the [import kit](../import_kit/) for shared data preparation contracts.
For a program, follow [Making programs](MAKING_PROGRAMS.md) and the
[release kit](../release_kit/). Keep user libraries and credentials out of
source exports. Use the [live catalog](https://www.daedalmap.com/packs)
to check published availability independently of the source checkout.
