---
name: identify-location
description: Resolve latitude and longitude or place names to administrative areas, census tracts and stable geographic IDs.
---

# Identify location

Example request: "Which county and census areas contain 39.7392, -104.9903 in Denver?"

Use the daedalmap-geometry connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use the country-specific layer when available. Check that the requested date is supported before using historical results.

1. Check coordinate order and range. For points use resolve_point and only request resolve_deep_point when finer detail is needed. For names use convert_reference with known parent context.
2. Use get_loc_id_info to confirm hierarchy and date. Present candidates for ambiguous names. A gap in a country layer may require GLOBAL coverage and does not establish water.
3. Show the matched level, ID and source year. Flag possible parent-country matches for territories and neighbouring districts for separately administered cities. Keep uncertain matches out of automatic joins.

Keep the original input alongside the stable ID. Give the source edition when available and identify anything requiring verification. If a limit or error prevents completion, report what was checked and what remains unresolved.
