---
name: compare-countries
description: Compare countries by GDP, income, trade, health or other World Bank indicators over time.
---

# Compare countries

Example request: "Which countries are UN 076 and 380? Compare GDP in current US dollars in 2020."

Use the daedalmap-research connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use get_catalog to find the relevant pack and get_pack to confirm its metrics and coverage. Retrieve supported rows with get_data.

1. Preserve leading zeros when converting UN M49 codes. Keep the requested country order and distinguish aggregates from individual countries.
2. Find the indicator in get_pack. Match currency basis, total versus per person, and current versus constant prices. Use a common edition and exact year for rankings.
3. Build a country-by-year table with IDs and units. Check every requested pair, show gaps, and exclude mismatched years from rankings. If two publishers differ, show their definitions and editions separately.

Cite the publisher, series or event ID, units where relevant and actual dates. Label substitutions and missing observations explicitly. If a limit or error prevents completion, report what was checked and what remains unresolved.
