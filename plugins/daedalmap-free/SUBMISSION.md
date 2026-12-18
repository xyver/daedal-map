# DaedalMap Free Geography store submission

Status: OpenAI portal draft uploaded on 2026-11-11. The user reports tool scanning and domain verification completed. Review submission and approval are not recorded here. Claude connector submission is being prepared separately.

The free production MCP endpoint is /mcp/free. The OpenAI package source uses https://app.daedalmap.com/mcp/free?registry=openai in .mcp.json; the Claude connector submission uses https://app.daedalmap.com/mcp/free?registry=claude. These optional URL tags distinguish the listing endpoint when a client preserves the query string. They do not identify a person or prove that a tool call came from a directory suggestion. Updating these source files does not update either live listing; submit each URL through its store controls. The package source is .codex-plugin/plugin.json, .mcp.json, and assets/icon.svg in this directory.

Claude's portal fields, tool test checklist, and fresh-chat prompts are in [CLAUDE_SUBMISSION.md](CLAUDE_SUBMISSION.md).

## Listing text

DaedalMap — Geography & Data is the product positioning on the agent setup page. The existing store listing name is DaedalMap Geography. The official assistant connections use the bounded `/mcp/free` tool set.

- Name: DaedalMap Geography
- One-line description: Geographic IDs and data
- Description: Resolve geographic identities, convert location codes, retrieve boundaries, join datasets, query maintained statistics, and access remote climate observations through a shared loc_id. Coverage varies by source and location.
- Documentation: https://www.daedalmap.com/agents
- Support: https://www.daedalmap.com/support
- Privacy: https://www.daedalmap.com/privacy
- Terms: https://www.daedalmap.com/terms
- Publisher website: https://www.daedalmap.com
- Authentication: none for this free endpoint
- Data handling: first-party DaedalMap MCP service; verify portal answers against the current privacy policy and live telemetry before submission.

Check the text against the live tool list and website before copying it to either portal. Select the closest truthful portal category; do not claim an MCP App UI or paid-account access for this candidate.

## Reviewer flows

The OpenAI package has six positive and three negative cases with observable expected behavior. The Global Resources case must inspect `get_pack(pack_id="global_resources", source_id="msha_mines")`, then call `get_data` with the same pack and source IDs and source-specific metric IDs. Run that case only after the corrected 1.0.0 pack is staged and published. Use those same prompts in fresh ChatGPT and Claude conversations. Also try an indirect geography request and a follow-up that reuses a returned `loc_id`. Record tool selection, arguments, response, elapsed time, and any failure for each case. Check that an unrelated request does not invoke DaedalMap and that paid-pack and above-ceiling requests receive a clear denial or narrowing path without a charge.

The November 11 ChatGPT custom-connector checks passed the Canada WDI query in a fresh chat, Fairfax conversion and parent follow-up, unrelated-email nonactivation, paid-earthquake denial, and the 100-row single-call ceiling. The Brazil municipality-code probe correctly returned ambiguity across matching reference systems; its review expectation now permits that result. After the catalog update deployed, two separate fresh ChatGPT chats confirmed that `get_catalog(data)` returns `eligible` for `world_bank_wdi`, `un_wpp`, and `un_sdg`, and `blocked_paid_pack` for `world_factbook`. The first chat quoted the catalog's caveat that eligibility does not guarantee material clearance or an API-ready source. The second distinguished successful Canada 2020 row queries for WDI and WPP from an `unknown_source` failure for the UN SDG pack-level query; it did not count UN SDG as confirmed retrievable. This passes the catalog review behavior. The UN SDG resolver was subsequently fixed in public commit `2613de1`: the pre-fix hosted source query passed while the MCP pack query failed, and the settled post-fix hosted suite passed 3/3, including source groups `01` and `17`. A subsequent ChatGPT query using `pack_id: "un_sdg"` without `source_id` returned source `01`, three `ind_1_1_1` rows, and no error or warnings. This closes the tested UN SDG browser regression; the corrected 0.1.1 package has not yet been scanned in the portal.

The first OpenAI portal draft upload flagged pricing language in the listing description, an inconclusive automated privacy-policy assessment, and incomplete review information. Package version 0.1.1 removes access and pricing claims from the listing copy. The five positive and three negative test cases are present in the ZIP; the reviewer video URL was supplied through the portal rather than `review.demo_recording_url` in the ZIP. Check Review information → Review details for any other missing fields. The privacy finding requires checking the published policy against OpenAI's stated requirements; an inconclusive automated assessment is not evidence of a policy failure.

The subsequent portal draft blocked review with “Scan tools before submitting.” Its MCP card showed “Domain not verified,” no discovered tools, and a 404 at `https://app.daedalmap.com/.well-known/openai-apps-challenge`. Public commit `c60f2e9` added the plain-text challenge route, and anonymous `/mcp/free` `tools/list` returned 13 tools. The first route served an incomplete token ending in `6`; the portal displayed a token ending in `68E` and rejected verification despite successful tool scanning. The route was corrected to the full displayed token. Verify the live body against the portal token before retrying domain verification. The privacy-policy assessment is a separate finding that may proceed to manual review.

Claude's suggested working prompts:

1. Get Canada's 2020 GDP in current US dollars from World Bank WDI on DaedalMap.
2. What is the DaedalMap loc_id for Fairfax County, Virginia?
3. In the USA administrative family, which area contains latitude 38.8977, longitude -77.0365?

The point tool requires a scope. GLOBAL and country scopes default to administrative boundaries. MARINE requires an explicit family. The November 11 hosted contract passed with `scope_id=USA` and `family=administrative`; the prompt names both. Treat these as test candidates until the live client results and selected release are recorded. Do not supply a fabricated expected numeric GDP value or a deeper administrative level than the service returns.

## Portal steps

- OpenAI: upload the ZIP as a draft with MCP, verify the publisher and endpoint domain, inspect the automated package and live tool scans, attach the final demo recording, submit for review, then publish only after approval. Review cases are in `plugin.json`; reviewer credentials, if ever required, belong in the secure portal rather than this repository.
- Claude: create an MCP connector draft with this HTTPS endpoint and no authentication, check every scanned tool title and applicable annotations, enter listing and company details, test every tool in Claude, and review all policy declarations before Submit. Claude may list a passing submission automatically as a Community connector, so Submit is a public launch step.

Official procedures: https://developers.openai.com/plugins/deploy/submission and https://claude.com/docs/connectors/building/submission .
