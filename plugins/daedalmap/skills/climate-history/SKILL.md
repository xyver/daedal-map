---
name: climate-history
description: Look up historical temperature, precipitation and other climate measurements for a place or coordinates using NASA POWER or ERA5-Land.
---

# Climate history

Example request: "What was the average temperature in Paris, France in August 2003?"

Use the daedalmap-research connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use get_catalog to find the relevant pack and get_pack to confirm its metrics and coverage. Retrieve supported rows with get_data.

1. Confirm whether the user means a point or an area. Resolve the site and inspect coverage for the requested metric, dates and spatial method.
2. Distinguish observed or reanalysis data from projections and retrieval plans. Check units, time basis and completeness before calculating an average or total. Do not sum temperatures.
3. Report the location, spatial aggregation, period and source. If the provider fails, distinguish the failure from a valid empty result.

Cite the publisher, series or event ID, units where relevant and actual dates. Label substitutions and missing observations explicitly. If a limit or error prevents completion, report what was checked and what remains unresolved.
