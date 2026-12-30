from __future__ import annotations

from datetime import datetime, timedelta, timezone
from html import escape
from typing import Callable, Iterable

from contracts.catalog_products import (
    supports_mcp,
    is_paid,
    product_policy,
    server_profile as data_pack_server_profile,
)
from contracts.tool_families import (
    agent_data_workflow,
    pack_mcp_server_profile as tool_family_server_profile,
    tool_family_catalog_entry,
    tool_family_ids,
)

# Canonical public origins. The apex host 301s to www, so machine-facing files
# always link www directly.
DEFAULT_SITE_ORIGIN = "https://www.daedalmap.com"
DEFAULT_APP_ORIGIN = "https://app.daedalmap.com"
LOC_ID_GUIDE_PATH = "/loc_id"
CONTACT_EMAIL = "contact@daedalmap.com"


_PACK_PROVIDER: Callable[[], Iterable[dict]] | None = None


def set_pack_provider(provider: Callable[[], Iterable[dict]] | None) -> None:
    """Register the host's published-catalog product rows as source of truth.

    The site and app pass admitted records from their prewarmed catalogs. The
    provider is read each time so catalog refreshes update static discovery
    surfaces. Missing or empty catalog data stays empty; there is no code roster
    fallback.
    """
    global _PACK_PROVIDER
    _PACK_PROVIDER = provider


def _current_pack_records() -> tuple[dict, ...]:
    if _PACK_PROVIDER is None:
        return ()
    try:
        rows = _PACK_PROVIDER()
    except Exception:
        return ()
    records: list[dict] = []
    seen: set[str] = set()
    for row in rows or ():
        if not isinstance(row, dict):
            continue
        pack_id = str(row.get("pack_id") or "").strip()
        if not pack_id or pack_id in seen:
            continue
        seen.add(pack_id)
        records.append(row)
    return tuple(records)


def current_pack_ids() -> tuple[str, ...]:
    return tuple(str(pack["pack_id"]) for pack in _current_pack_records())


def _pack_records_by_id() -> dict[str, dict]:
    return {str(pack["pack_id"]): pack for pack in _current_pack_records()}


def _facade_records() -> tuple[dict, ...]:
    return tuple(pack for pack in _current_pack_records() if supports_mcp(pack))


def facade_pack_ids() -> tuple[str, ...]:
    """Catalog products that expose the standard discovery and query tools."""
    return tuple(str(pack["pack_id"]) for pack in _facade_records())


def free_pack_ids() -> tuple[str, ...]:
    return tuple(
        str(pack["pack_id"])
        for pack in _current_pack_records()
        if _valid_is_paid(pack) is False
    )


def paid_pack_ids() -> tuple[str, ...]:
    return tuple(
        str(pack["pack_id"])
        for pack in _current_pack_records()
        if _valid_is_paid(pack) is True
    )


def _valid_is_paid(pack: dict) -> bool | None:
    if pack.get("product_policy_unverified"):
        return None
    try:
        return is_paid(pack)
    except (TypeError, ValueError):
        return None


def pack_count() -> int:
    return len(current_pack_ids())


def pack_label(pack_id: str) -> str:
    pack = _pack_records_by_id().get(pack_id) or {}
    return str(pack.get("pack_name") or pack.get("display_name") or pack.get("title") or pack_id)


def free_pack_csv() -> str:
    return ", ".join(free_pack_ids())


def paid_pack_csv() -> str:
    return ", ".join(paid_pack_ids())


def free_pack_display_csv() -> str:
    return ", ".join(pack_label(pack_id) for pack_id in free_pack_ids())


def paid_pack_display_csv() -> str:
    return ", ".join(pack_label(pack_id) for pack_id in paid_pack_ids())


def render_for_agents_registry_quickstart() -> str:
    """Render the human quickstart from the same registries as MCP discovery."""
    steps = "".join(
        "<li>Call <code>{tool}</code>: {outcome}</li>".format(
            tool=escape(str(step.get("tool") or "")),
            outcome=escape(str(step.get("outcome") or "")),
        )
        for step in agent_data_workflow()
    )
    geography = tool_family_catalog_entry("geography")
    tools = "".join(
        "<li><code>{name}</code> - {summary}</li>".format(
            name=escape(str(tool.get("name") or "")),
            summary=escape(str(tool.get("summary") or "")),
        )
        for tool in geography.get("tools") or []
    )
    data_tools = "".join(
        "<li><code>{name}</code> - {summary}</li>".format(
            name=escape(entry["name"]),
            summary=escape(entry["description"].split(". ", 1)[0].rstrip(".") + "."),
        )
        for entry in data_tool_entries()
    )
    access_note = (
        escape(DATA_TOOL_ACCESS_NOTE)
        .replace("`get_catalog`", "<code>get_catalog</code>")
        .replace("`get_pack`", "<code>get_pack</code>")
    )
    return (
        "<h2>First successful flow</h2>"
        f'<ol class="detail-list">{steps}</ol>'
        "<p>Each successful row query returns <code>resolved_query</code>; copy it to rerun the resolved request deterministically.</p>"
        "<h2>Data tools</h2>"
        f'<ul class="detail-list">{data_tools}</ul>'
        f"<p>{access_note}</p>"
        "<h2>Choose your first geography job</h2>"
        f'<ul class="detail-list">{tools}</ul>'
        '<p><a class="docs-next-link" href="/docs/geometry-tools">Open the geography tool guide</a></p>'
    )


def example_free_pack_ids(limit: int = 4) -> tuple[str, ...]:
    """Current free packs to name in examples; never a hand-written list."""
    return free_pack_ids()[:limit]


def example_facade_ids(limit: int = 6) -> tuple[str, ...]:
    return facade_pack_ids()[:limit]


def _code_list(items, *, prefix: str = "", conjunction: str = "or") -> str:
    quoted = [f"`{prefix}{item}`" for item in items]
    if len(quoted) <= 1:
        return "".join(quoted)
    return ", ".join(quoted[:-1]) + f", {conjunction} {quoted[-1]}"


def facade_link_bullets(app_origin: str) -> str:
    lines: list[str] = []
    base = app_origin.rstrip("/")
    for pack in _facade_records():
        pack_id = str(pack["pack_id"])
        line = f"- [{pack_id}]({base}/mcp/{pack_id})"
        try:
            alias = product_policy(pack).get("registry_search_alias")
        except (TypeError, ValueError):
            alias = None
        if alias:
            line += f" - registry-published under the searchable name `{alias}`"
        lines.append(line)
    return "\n".join(lines)


def facade_server_json_lines(app_origin: str) -> str:
    base = app_origin.rstrip("/")
    return "\n".join(
        f"- `GET {base}/mcp/{pack['pack_id']}/server.json` (registry name `{data_pack_server_profile(pack).get('name')}`)"
        for pack in _facade_records()
    )


def facade_transport_lines(app_origin: str) -> str:
    base = app_origin.rstrip("/")
    lines: list[str] = []
    for pack_id in facade_pack_ids():
        lines.append(f"- `GET {base}/mcp/{pack_id}`")
        lines.append(f"- `POST {base}/mcp/{pack_id}`")
    return "\n".join(lines)


def geography_tools_section(app_origin: str) -> str:
    """Registry-driven markdown block for geography/utility tool families.

    Tool families (e.g. geography) are not data products, so they are surfaced
    here from tool_family_ids() so the
    machine-readable agent surfaces advertise the free loc_id spine tools.
    """
    base = app_origin.rstrip("/")
    blocks: list[str] = []
    for family_id in tool_family_ids():
        entry = tool_family_catalog_entry(family_id)
        profile = tool_family_server_profile(family_id)
        tool_line = ", ".join(f"`{tool.get('name')}`" for tool in (entry.get("tools") or []))
        blocks.append(
            f"- `{family_id}` utility family (free per-call allowance) - {entry.get('description')}\n"
            f"  - facade: `{base}/mcp/{family_id}` (registry name `{profile.get('name')}`)\n"
            f"  - tools: {tool_line}\n"
            f"  - also reachable on the umbrella `{base}/mcp`; free within each tool's per-call allowance, account credit above it"
        )
    return "\n".join(blocks)


def data_tool_entries() -> list[dict[str, str]]:
    """Published data query and event drill-down tools, from the MCP data contract."""
    from contracts.mcp_data_contract import (
        DATA_QUERY_TOOL_IDS,
        DATA_RELATIONSHIP_TOOL_IDS,
        DATA_TOOL_DESCRIPTIONS,
    )
    from contracts.mcp_surface import build_tool_definitions

    published = {str(definition.get("name") or "") for definition in build_tool_definitions()}
    names = [*sorted(DATA_QUERY_TOOL_IDS), *sorted(DATA_RELATIONSHIP_TOOL_IDS)]
    return [
        {"name": name, "description": DATA_TOOL_DESCRIPTIONS[name]}
        for name in names
        if name in published
    ]


DATA_TOOL_ACCESS_NOTE = (
    "Check `hosted_access` in `get_catalog` or `get_pack` for current pricing and free limits "
    "before you query it."
)


def data_tools_section() -> str:
    """Markdown block for the data query tools that follow get_catalog and get_pack."""
    lines = [f"- `{entry['name']}` - {entry['description']}" for entry in data_tool_entries()]
    lines.append(f"- {DATA_TOOL_ACCESS_NOTE}")
    return "\n".join(lines)


def geography_workflow_section() -> str:
    """Return question-first instructions for the current geography MCP roster."""
    return (
        "1. Point to loc_id: call `resolve_point` with one coordinate or a bounded array; check the returned hierarchy for covered levels. For deeper administrative coverage, group results by `deep_scope_loc_id` and pass it as `shallow_loc_id` to `resolve_deep_point` on the same Geometry connection with the original coordinates.\n"
        "2. What a loc_id is directly connected to in the selected reference graph: call `get_loc_id_info`; results are capped per ID and say when more connections exist.\n"
        "3. Dataset to loc_id: pass bounded named columns to `identify_dataset_geography`; it selects only a recognized code column or coordinate pair. If a code column was selected, declare one country_scope and call `identify_reference_system` on its bounded values to determine the system. Resolve a known outside code or name with `convert_reference` and omit `to_system`; provide `to_system` only when another reference system is the desired output.\n"
        "4. Shape lookup: call `get_shape` with an exact loc_id and default `include_polygon=false` for availability, bbox, and centroid. A response without polygons can still use shape data. Set `include_polygon=true` only when shape coordinates are needed. If the requested record is historical, return it first; present any `supersession` prompt as a second question and do not fetch the successor until the caller chooses it.\n"
        "5. Coverage discovery: call `get_catalog(catalog='geometry')`, then `get_geography(scope_id='<ISO3>')` for a scope's families or `get_geography(family_id='<family>')` for its scopes. Known vintage years do not prove effective coverage.\n"
        "6. Relationship between two loc_ids: call `compare_geographies`. Obtain descendant loc_ids through the explicit scope resolver before requesting their shapes.\n"
        "7. Batch rule: use a bounded batch where supported; split deep work by Admin1 owner.\n"
        "8. If the right path is unclear: call `get_tool_help` with a topic, then with one exact visible tool name. Future estimate/create/status builder contracts are retained internally but are not part of the public MCP roster."
    )


def data_pack_count_label() -> str:
    return str(pack_count())


def coverage_section(app_origin: str, site_origin: str) -> str:
    return (
        "## Coverage\n\n"
        "- Data: The live catalog lists stored data packs and remote data bridges separately. "
        f"Call GET {app_origin}/api/v1/catalog for the live pack index and each pack's access lane.\n"
        "- Geography: global baseline and published country detail. "
        f"Call `get_catalog(catalog='geometry')` or GET {app_origin}/api/v1/geometry/catalog for current country and family coverage.\n"
        f"- Downloads: [{site_origin}/downloadable/]({site_origin}/downloadable/) - programs, data packs, and geometry packages\n"
    )


def pack_sentence() -> str:
    return ", ".join(facade_pack_ids())


def free_vs_paid_sentence() -> str:
    return (
        f"Free packs: {free_pack_csv()}. "
        f"Paid packs, charged per call from account credit: {paid_pack_csv()}."
    )


def agent_ai_plugin_description_for_model(*, app_origin: str, docs_origin: str, include_examples: bool) -> str:
    base = (
        "Resolve geographic references to loc_id identities, inspect relationships, discover and "
        "retrieve reusable geometry, follow published crosswalks, and query the currently published "
        "data packs. Discover Identity Bridges and Remote Data Bridges via /mcp/bridges. "
        f"For remote MCP, use {app_origin.rstrip('/')}/mcp/free/research for evidence or {app_origin.rstrip('/')}/mcp/free/geometry for geographic preparation"
    )
    if include_examples:
        base += (
            f" and read {docs_origin.rstrip('/')}/agents. "
            "For raw HTTP discovery, start with GET /api/v1/catalog, then GET /api/v1/packs/{pack_id}, "
            "then POST /api/v1/query/dataset. "
        )
    else:
        base += (
            ". Append /server.json to the selected URL for metadata. "
            "For raw HTTP discovery, start with GET /api/v1/catalog, then GET /api/v1/packs/{pack_id}, "
            "then POST /api/v1/query/dataset with the structured body from quick_start.first_query_template. "
        )
    base += (
        "Compatible data packs join directly through loc_id. The administrative spine is the main "
        "join surface; postal, watershed, Indigenous land, forest, and other geography families "
        "retain distinct identities and connect through published crosswalks when one exists. "
        "Geography tools use loc_id as the durable identifier. Start with get_tool_help(topic='geometry'), "
        "then get_catalog(catalog='geometry') and get_geography for country and family coverage. "
        "Use identify_reference_system when an input column is unknown. "
        "resolve_point, resolve_deep_point, get_loc_id_info, and get_shape accept a bounded batch. "
        "request_id is optional but recommended for tracing and idempotency. "
        f"{free_vs_paid_sentence()}"
    )
    return base


PRIMARY_MCP_CONNECTIONS = (
    ("/mcp/free/research", "DaedalMap Research (free)", "Start with a place, discover data, prepare an optional corpus and retrieve evidence."),
    ("/mcp/free/geometry", "DaedalMap Geometry (free)", "Prepare geographic columns, convert codes and inspect eligible boundaries within free limits."),
    ("/mcp/research", "DaedalMap Research", "Use the same research workflow with standard hosted access."),
    ("/mcp/geometry", "DaedalMap Geometry", "Prepare geographic columns, convert codes, inspect crosswalks and retrieve boundaries."),
    ("/mcp/account", "Account credit", "Use the combined tool set with a scoped API key in X-API-Key."),
)

COMPATIBILITY_MCP_CONNECTIONS = (
    ("/mcp/free/geography", "Free Geography & Boundaries", "Same free tools and limits as /mcp/free/geometry. Existing clients can stay connected."),
    ("/mcp/free", "Combined free tools", "Keep this URL for existing assistant installations that use the combined free tool set."),
    ("/mcp", "Combined", "Use Geography, Data Packs, and bridges from one connection."),
    ("/mcp/free/data", "Free Data Explorer", "Discover free data packs and retrieve bounded observations or event details."),
    ("/mcp/geography", "Geography", "Resolve coordinates and reference codes, inspect identities, and retrieve shapes."),
    ("/mcp/data", "Data Packs", "Discover packs and query rows or exact disaster events."),
    ("/mcp/bridges", "Identity Bridges and Remote Data Bridges", "Query external identities and discover provider indexes. Retrieve observations on /mcp/data."),
    ("/mcp/reverse-geocoding", "Reverse Geocoding", "Resolve coordinates with the existing point lookup tools."),
    ("/mcp/boundaries", "Boundaries", "Inspect shapes through the existing boundary connector."),
)

# Keep catalog consumers on the complete, flat list.
HOSTED_MCP_CONNECTIONS = PRIMARY_MCP_CONNECTIONS + COMPATIBILITY_MCP_CONNECTIONS


def hosted_mcp_connections_section(app_origin: str, site_origin: str) -> str:
    def links(connections):
        return "".join(
            f"- **{label}**: `{app_origin.rstrip('/')}{path}` ? {purpose}\n"
            for path, label, purpose in connections
        )

    return (
        "## Hosted MCP connections\n\n"
        + links(PRIMARY_MCP_CONNECTIONS)
        + "\n### Existing connections and specialist tools\n\n"
        + links(COMPATIBILITY_MCP_CONNECTIONS)
        + f"\nUse Streamable HTTP. See {site_origin}/agents for official assistant setup and "
        f"{site_origin}/devs for local MCP programs, downloads, and self-hosting.\n\n"
    )


def render_app_llms_txt(*, app_origin: str = DEFAULT_APP_ORIGIN, site_origin: str = DEFAULT_SITE_ORIGIN) -> str:
    return (
        "# DaedalMap — Geography & Data\n\n"
        "This host is the human-facing app at app.daedalmap.com.\n"
        "Agents, crawlers, and developer bots can use the MCP server and agent docs below.\n\n"
        f"{hosted_mcp_connections_section(app_origin, site_origin)}"
        "## Combined MCP metadata\n"
        f"- Combined MCP server: {app_origin}/mcp\n"
        f"- MCP server metadata: {app_origin}/mcp/server.json\n"
        "- Registry identity: com.daedalmap/county-map\n"
        "- Current transport: streamable HTTP\n"
        "- MCP wraps the same discovery and execution lane as the hosted API\n\n"
        "## Agent lane\n"
        f"- Start here for agents: {site_origin}/agents\n"
        f"- Developer guide: {site_origin}/devs\n"
        f"- Agent examples: {site_origin}/docs/agent-examples\n"
        f"- loc_id guide: {site_origin}{LOC_ID_GUIDE_PATH}\n"
        f"- Geometry tools: {site_origin}/docs/geometry-tools\n"
        f"- Full machine-readable guide: {site_origin}/llms-full.txt\n\n"
        "## Live machine-facing endpoints\n"
        f"- GET {app_origin}/mcp/server.json\n"
        f"- GET {app_origin}/mcp\n"
        f"- POST {app_origin}/mcp\n"
        f"- GET {app_origin}/api/v1/guide\n"
        f"- GET {app_origin}/api/v1/catalog\n"
        f"- GET {app_origin}/api/v1/packs/{{pack_id}}\n"
        f"- POST {app_origin}/api/v1/query/dataset\n\n"
        "## Complete public catalog snapshots\n"
        f"- Data catalog: {app_origin}/api/v1/catalog/download\n"
        f"- Geometry discovery: {app_origin}/api/v1/geometry/catalog\n"
        "- Use the catalog endpoints instead of crawling underlying object paths.\n\n"
        f"{coverage_section(app_origin, site_origin)}\n"
        "## Geography utility tools (free per-call allowance)\n"
        "Geographic reference and geometry tools, free within each tool's per-call allowance: resolve coordinates and codes, inspect loc_id identities and relationships, discover published coverage, retrieve boundaries, and follow available crosswalks without flattening distinct geography families.\n"
        f"{geography_tools_section(app_origin)}\n\n"
        "### Choose the tool by question\n"
        f"{geography_workflow_section()}\n\n"
        "## Data Packs\n"
        f"{data_tools_section()}\n\n"
        "For MCP `get_data`, pass `pack_id`. Optional `source_id` selects one published source in that pack. "
        "For `get_event`, use the original `pack_id`, the result's `source_id`, and the row's exact `event_id`. For maps, request `include=[\"geometry\"]` with `geometry_mode=footprint_summary` before loading polygons.\n\n"
        "## Identity Bridges and Remote Data Bridges\n\n"
        "Call `list_bridges` with optional `type` of `identity` or `remote_data`. "
        "Use `get_bridge` and `query_bridge` for external identities. For remote observations use `get_pack` and `get_data` on /mcp/data or the combined endpoint.\n\n"
        "## App UI\n"
        f"- Human-facing app: {app_origin}\n"
        f"- Website and docs: {site_origin}\n"
        f"- Source coverage: {site_origin}/docs/source-map\n"
        f"- Data packs: {site_origin}/packs\n"
        "- GitHub (open runtime): https://github.com/xyver/daedal-map\n\n"
        "## Crawlers and bots\n"
        "Use the MCP server and agent API lane above. request_id is optional but recommended for tracing and idempotency. Keep requests narrow and respect rate limits; broad live scans may be rejected with guidance.\n"
    )


def render_site_llms_txt(*, app_origin: str = DEFAULT_APP_ORIGIN, site_origin: str = DEFAULT_SITE_ORIGIN) -> str:
    return (
        "# DaedalMap — Geography & Data\n\n"
        "> Agents and crawlers: start with the MCP endpoint and agent reference below.\n\n"
        "DaedalMap exposes geographic reference and geometry tools, maintained data packs, a live remote MCP server, and a hosted HTTP API.\n"
        "This file routes agents to hosted endpoints and copyable requests.\n\n"
        "## Start here\n\n"
        f"- Agent interface: [{site_origin}/agents]({site_origin}/agents) - endpoint, tool entry points, and first call\n"
        f"- Local developer guide: [{site_origin}/devs]({site_origin}/devs) - free programs, local MCP servers, and source setup\n"
        f"- Agent examples: [{site_origin}/docs/agent-examples]({site_origin}/docs/agent-examples) - copyable MCP and HTTP requests\n"
        f"- Umbrella MCP endpoint: [{app_origin}/mcp]({app_origin}/mcp)\n"
        f"- MCP server metadata: [{app_origin}/mcp/server.json]({app_origin}/mcp/server.json)\n"
        f"- HTTP discovery: [{app_origin}/api/v1/guide]({app_origin}/api/v1/guide), [{app_origin}/api/v1/catalog]({app_origin}/api/v1/catalog), [{app_origin}/api/v1/packs/{{pack_id}}]({app_origin}/api/v1/packs/{{pack_id}})\n"
        f"- Catalogs: [data]({app_origin}/api/v1/catalog/download), [geometry]({app_origin}/api/v1/geometry/catalog/download)\n"
        f"- Expanded machine guide: [{site_origin}/llms-full.txt]({site_origin}/llms-full.txt)\n\n"
        f"{hosted_mcp_connections_section(app_origin, site_origin)}"
        "## Product surface\n\n"
        "DaedalMap is geographic interoperability infrastructure: durable loc_id identities, reusable geometry, published crosswalks, and maintained data over one reference graph. Maps, Research, Ops, downloads, and agent tools are access surfaces over that foundation.\n\n"
        f"- [{site_origin}/]({site_origin}/) - project overview and conversion entrance\n"
        f"- [{site_origin}/geometry]({site_origin}/geometry) - published country geometry, families, representations, sources, and QA\n"
        f"- [{site_origin}/explore]({site_origin}/explore) - Mapping overview and local program download\n"
        f"- [{site_origin}/research]({site_origin}/research) - Research MCP, source-backed examples, and local program download\n"
        f"- [{site_origin}/ops]({site_origin}/ops) - hosted live watch over focused feeds\n"
        f"- [{site_origin}/feeds]({site_origin}/feeds) - hosted live-feed status surface under Ops\n"
        f"- [{site_origin}/agents]({site_origin}/agents) - machine-facing agent interface reference\n"
        f"- [{site_origin}/devs]({site_origin}/devs) - local programs, MCP servers, and source setup\n"
        f"- [{site_origin}/docs/agent-examples]({site_origin}/docs/agent-examples) - copyable requests\n"
        f"- [{site_origin}/tools]({site_origin}/tools) - local program library and Launcher download\n"
        f"- [{site_origin}/packs]({site_origin}/packs) - public pack catalog\n"
        f"- [{site_origin}/downloadable/]({site_origin}/downloadable/) - downloads: programs, data packs, and geometry packages\n"
        f"- [{site_origin}/about]({site_origin}/about) - founder, mission, open-engine framing\n"
        "- [https://github.com/xyver/daedal-map](https://github.com/xyver/daedal-map) - open engine source (self-host path)\n\n"
        "## Recommended hierarchy\n\n"
        "- Developers configuring clients start at `/devs`\n"
        "- Agents reading HTML start at `/agents`\n"
        "- Bots and crawlers start at `/llms.txt`\n"
        "- Use `/mcp` for a combined client or select a focused MCP connection above\n"
        "- Direct HTTP clients should use `/api/v1/guide`, `/api/v1/catalog`, `/api/v1/packs/{pack_id}`, and `/api/v1/query/dataset`\n"
        "- Pack-specific MCP facades are listed in the expanded guide\n\n"
        "## Live endpoints\n\n"
        f"- [GET /mcp/server.json]({app_origin}/mcp/server.json)\n"
        f"- [GET /mcp]({app_origin}/mcp)\n"
        f"- [POST /mcp]({app_origin}/mcp)\n"
        f"- [GET /api/v1/guide]({app_origin}/api/v1/guide)\n"
        f"- [GET /api/v1/catalog]({app_origin}/api/v1/catalog)\n"
        f"- [GET /api/v1/packs/{{pack_id}}]({app_origin}/api/v1/packs/{{pack_id}})\n"
        f"- [POST /api/v1/query/dataset]({app_origin}/api/v1/query/dataset)\n\n"
        f"{coverage_section(app_origin, site_origin)}\n"
        "## Registry facades\n\n"
        f"{facade_link_bullets(app_origin)}\n\n"
        "## Geography utility tools (free per-call allowance)\n\n"
        "A geographic reference and geometry family, free within each tool's per-call allowance: resolve coordinates and codes, inspect loc_id identities and relationships, discover country and family coverage, retrieve boundaries, and follow published crosswalks. The administrative spine is the main join surface; other geography families retain distinct identities.\n\n"
        f"{geography_tools_section(app_origin)}\n\n"
        "### Choose the tool by question\n\n"
        f"{geography_workflow_section()}\n\n"
        "## Data Packs\n\n"
        f"{data_tools_section()}\n\n"
        "For MCP `get_data`, pass `pack_id`. Optional `source_id` selects one published source in that pack. "
        "For `get_event`, use the original `pack_id`, the result's `source_id`, and the row's exact `event_id`. For maps, request `include=[\"geometry\"]` with `geometry_mode=footprint_summary` before loading polygons.\n\n"
        "## Identity Bridges and Remote Data Bridges\n\n"
        "Call `list_bridges` with optional `type` of `identity` or `remote_data`. "
        "Use `get_bridge` and `query_bridge` for external identities. For remote observations use `get_pack` and `get_data` on /mcp/data or the combined endpoint.\n\n"
        "## Current live contract\n\n"
        "- MCP discovery first is valid: read `server.json`, then call `tools/list`, then follow `get_catalog` -> `get_pack` -> `get_data`\n"
        "- Free discovery first: `guide`, `catalog`, and pack detail\n"
        "- `request_id` is optional but recommended for tracing and idempotency\n"
        "- Paid execution second: an unpaid request to `POST /api/v1/query/dataset` returns `402` with the exact price before any charge\n"
        "- MCP is a wrapper over the same underlying hosted discovery and paid execution lanes\n"
        "- Paid MCP calls on `/mcp` return `payment_choice_required`; pay with account credit on `/mcp/account` (`X-API-Key`)\n\n"
        "## Related docs\n\n"
        f"- [For AI agents]({site_origin}/agents)\n"
        f"- [Developer guide]({site_origin}/devs)\n"
        f"- [Agent Examples]({site_origin}/docs/agent-examples)\n"
        f"- [loc_id Guide]({site_origin}{LOC_ID_GUIDE_PATH})\n"
        f"- [Geometry Family Definitions]({site_origin}/docs/geometry-families)\n"
        f"- [Geometry Tools]({site_origin}/docs/geometry-tools)\n"
        "- [GitHub (open runtime)](https://github.com/xyver/daedal-map)\n"
    )


def render_site_llms_full(*, app_origin: str = DEFAULT_APP_ORIGIN, site_origin: str = DEFAULT_SITE_ORIGIN) -> str:
    return (
        "# DaedalMap — Geography & Data\n\n"
        "This file is the expanded machine-oriented guide to the live hosted DaedalMap bot lane.\n"
        "Use this guide for the full hosted agent contract, endpoint list, and current tool roster.\n\n"
        "## Lane split\n\n"
        "- `www.daedalmap.com` is the documentation and marketing lane\n"
        "- `app.daedalmap.com` is the human-facing runtime\n"
        f"- `{app_origin}/mcp` supports existing combined clients\n"
        "- bots should use the MCP server first and the direct HTTP API second\n"
        "- bots should not treat the human mapping app as the primary programmable interface\n\n"
        "## Canonical bot docs\n\n"
        f"- [For AI agents]({site_origin}/agents) - endpoint, tool entry points, and first call\n"
        f"- [Local developer guide]({site_origin}/devs) - free programs, local MCP servers, and source setup\n"
        f"- [Agent Examples]({site_origin}/docs/agent-examples) - copyable MCP and HTTP requests\n"
        f"- [loc_id Guide]({site_origin}{LOC_ID_GUIDE_PATH})\n"
        f"- [Geometry Tools]({site_origin}/docs/geometry-tools)\n"
        f"- [Geometry Family Definitions]({site_origin}/docs/geometry-families)\n\n"
        f"{hosted_mcp_connections_section(app_origin, site_origin)}"
        "Use the combined endpoint for cross-family work or choose a focused endpoint for one tool family.\n"
        "Direct HTTP clients use the hosted `/api/v1/...` discovery and query endpoints.\n"
        f"Pack-specific MCP endpoints use `{app_origin}/mcp/{{pack_id}}`.\n\n"
        "## Hosted bot entry points\n\n"
        f"- `GET {app_origin}/mcp/server.json`\n"
        f"{facade_server_json_lines(app_origin)}\n"
        f"- `GET {app_origin}/api/v1/guide`\n"
        f"- `GET {app_origin}/api/v1/catalog`\n"
        f"- `GET {app_origin}/api/v1/packs/{{pack_id}}`\n"
        f"- `POST {app_origin}/api/v1/query/dataset`\n"
        f"- `GET {app_origin}/mcp`\n"
        f"- `POST {app_origin}/mcp`\n"
        f"{facade_transport_lines(app_origin)}\n\n"
        "## Complete public catalog snapshots\n\n"
        f"- Data: `{app_origin}/api/v1/catalog/download`\n"
        f"- Geometry: `{app_origin}/api/v1/geometry/catalog/download`\n"
        "- Use these bounded discovery surfaces instead of crawling the downloadable object tree.\n\n"
        f"{coverage_section(app_origin, site_origin)}\n"
        "## Geography utility tools (free per-call allowance)\n\n"
        "Alongside maintained data packs, DaedalMap exposes a geographic reference and geometry family that is free within each tool's per-call allowance. These tools resolve coordinates and codes, inspect loc_id identities and relationships, discover published country and family coverage, retrieve boundaries and bounding boxes, and follow available crosswalks. The administrative spine is the main join surface; postal, watershed, Indigenous land, forest, and other families retain distinct identities rather than being forced onto one universal key.\n\n"
        f"{geography_tools_section(app_origin)}\n\n"
        "### Choose the tool by question\n\n"
        f"{geography_workflow_section()}\n\n"
        "## Data Packs\n\n"
        f"{data_tools_section()}\n\n"
        "For MCP `get_data`, pass `pack_id`. Optional `source_id` selects one published source in that pack. "
        "For `get_event`, use the original `pack_id`, the result's `source_id`, and the row's exact `event_id`. For maps, request `include=[\"geometry\"]` with `geometry_mode=footprint_summary` before loading polygons.\n\n"
        "## Identity Bridges and Remote Data Bridges\n\n"
        "Call `list_bridges` with optional `type` of `identity` or `remote_data`. "
        "Use `get_bridge` and `query_bridge` for external identities. For remote observations use `get_pack` and `get_data` on /mcp/data or the combined endpoint.\n\n"
        "## Registry summary\n\n"
        "DaedalMap is a remote MCP server and hosted geographic reference, geometry, and data API for deterministic,\n"
        "geography-aware queries across the published Data Packs, with a global Geography baseline and country detail.\n"
        "Free discovery lives at `GET /api/v1/guide`, `GET /api/v1/catalog`, and\n"
        "`GET /api/v1/packs/{pack_id}`. Execution lives at `POST /api/v1/query/dataset`.\n"
        f"{free_pack_display_csv()} are free lanes. {paid_pack_display_csv()} challenge via HTTP `402`.\n"
        "MCP is available at `/mcp` and wraps the same hosted discovery and execution lane.\n"
        "Pack facades expose the currently published catalog products.\n\n"
        "Short bot-facing positioning:\n\n"
        "- loc_id resolution, reference identification, geometry discovery and retrieval, and published crosswalk tools, free within each tool's per-call allowance\n"
        "- remote MCP server for catalog-backed data queries\n"
        "- free discovery plus mixed free and paid structured retrieval\n"
        "- deterministic outputs over a maintained geographic reference graph and reusable geometry library\n"
        f"- the umbrella MCP supports existing combined clients. Pack facades such as `{pack_sentence()}` are narrow official-registry entrypoints over the same shared backend\n"
        "\n"
        "Suggested tags:\n\n"
        "- geographic intelligence\n"
        "- disaster intelligence\n"
        "- data API\n"
        "- MCP\n"
        "- remote MCP\n\n"
        "## First successful flow\n\n"
        "1. Read `GET /mcp/free/research/server.json`, then call `tools/list` on `POST /mcp/free/research`.\n"
        "2. Read `GET /api/v1/catalog` and one pack detail from `GET /api/v1/packs/{pack_id}`.\n"
        f"3. Make one bounded free request for {_code_list(example_free_pack_ids())}.\n"
        "4. Inspect returned rows, source information, and the resolved query.\n"
        "5. Free Research refuses paid work. Check standard Research access and pricing before authorizing any metered operation.\n"
        "`request_id` is optional and supports tracing and idempotent retries.\n\n"
        "## Current access behavior\n\n"
        f"- {free_pack_display_csv()} are free lanes\n"
        f"- {paid_pack_display_csv()} are challenge-first via HTTP `402`\n"
        "- Paid calls are charged from account credit through a scoped API key; new accounts start with free credit\n"
        "- Requests above the live source maximum reject before payment instead of charging\n\n"
        "## MCP note\n\n"
        "MCP exposes the same published data and geography contracts as the hosted API.\n"
        "Discovery, request limits, and payment behavior follow the selected pack.\n"
        f"For remote MCP, choose `{app_origin}/mcp/free/research` for evidence or `{app_origin}/mcp/free/geometry` for geographic preparation.\n"
        "If not, use the hosted HTTP API lane directly.\n"
        f"For official-registry discoverability, narrow facades such as {_code_list(example_facade_ids(), prefix=app_origin + '/mcp/', conjunction='and')} can be listed as pack-specific entrypoints without changing the runtime architecture.\n\n"
        "## Geography note\n\n"
        "Read the `loc_id` guide before assuming region filters behave the same across all packs.\n"
        "Country ids and hierarchical geography are common, but tsunami examples may also use reviewed named-water loc_ids such as `IHO1953-240001002` for the Mediterranean Sea; `XOO` is deprecated.\n\n"
        "## Public pages\n\n"
        "DaedalMap connects durable loc_id identities, reusable geometry, published crosswalks, and maintained data. These pages explain how to use that foundation.\n\n"
        f"- [{site_origin}/]({site_origin}/) - product overview and conversion entrance.\n"
        f"- [{site_origin}/geometry]({site_origin}/geometry) - published country geometry, families, representations, sources, QA, and downloads.\n"
        f"- [{site_origin}/explore]({site_origin}/explore) - Mapping overview and local program download.\n"
        f"- [{site_origin}/research]({site_origin}/research) - Research MCP, source-backed examples, and local program download.\n"
        f"- [{site_origin}/ops]({site_origin}/ops) - hosted live watch over focused feeds.\n"
        f"- [{site_origin}/feeds]({site_origin}/feeds) - live feed sources, cadence, and related packs.\n"
        f"- [{site_origin}/agents]({site_origin}/agents) - agent interface reference: endpoint, tool entry points, and first call.\n"
        f"- [{site_origin}/devs]({site_origin}/devs) - human setup guide for MCP clients, API keys, and HTTP.\n"
        f"- [{site_origin}/docs/agent-examples]({site_origin}/docs/agent-examples) - copyable MCP and HTTP requests.\n"
        f"- [{site_origin}/tools]({site_origin}/tools) - local program library and Launcher download.\n"
        f"- [{site_origin}/packs]({site_origin}/packs) - Public pack catalog.\n"
        f"- [{site_origin}/about]({site_origin}/about) - Founder, mission, open-engine framing.\n"
        f"- [{site_origin}/docs]({site_origin}/docs) - Docs index.\n"
        f"- [{site_origin}/pricing]({site_origin}/pricing) - Pricing.\n"
        f"- [{app_origin}]({app_origin}) - Hosted app (Explore mode default surface).\n"
        "- [https://github.com/xyver/daedal-map](https://github.com/xyver/daedal-map) - Open engine source (self-host path, contributor pipeline).\n"
    )


AI_CRAWLER_USER_AGENTS: tuple[str, ...] = (
    "GPTBot",
    "OAI-SearchBot",
    "ClaudeBot",
    "Claude-SearchBot",
    "PerplexityBot",
    "Googlebot",
    "Google-Extended",
    "Bingbot",
    "Applebot-Extended",
    "Amazonbot",
    "meta-externalagent",
    "CCBot",
)


def render_robots_txt(*, sitemap_url: str | None = None, llms_url: str | None = None) -> str:
    """robots.txt for every DaedalMap host: allow all crawlers and name the sitemap.

    The explicit Allow groups document the AI and search crawlers we want; the
    wildcard group already allows them. llms.txt is not a robots.txt directive,
    so it is named only in a comment.
    """
    lines = ["User-agent: *", "Allow: /", ""]
    for agent in AI_CRAWLER_USER_AGENTS:
        lines += [f"User-agent: {agent}", "Allow: /", ""]
    if sitemap_url:
        lines += [f"Sitemap: {sitemap_url}", ""]
    if llms_url:
        lines += ["# LLM guide (llms.txt convention; not a robots.txt directive):", f"# {llms_url}", ""]
    return "\n".join(lines)


def render_security_txt(*, canonical_url: str, site_origin: str = DEFAULT_SITE_ORIGIN, now: datetime | None = None) -> str:
    """RFC 9116 security.txt. Expires is always 180 days ahead, so it never lapses."""
    current = now or datetime.now(timezone.utc)
    expires = (current + timedelta(days=180)).replace(hour=0, minute=0, second=0, microsecond=0)
    return (
        f"Contact: mailto:{CONTACT_EMAIL}\n"
        f"Contact: {site_origin}/support\n"
        f"Expires: {expires.strftime('%Y-%m-%dT%H:%M:%SZ')}\n"
        "Preferred-Languages: en\n"
        f"Canonical: {canonical_url}\n"
        f"Policy: {site_origin}/terms\n"
    )
