---
name: population-trends
description: Compare population estimates, demographic trends and projections using UN World Population Prospects or supported census data.
---

# Population trends

Example request: "Compare Japan and Nigeria in 2000 and 2050 using UN population data."

Use the daedalmap-research connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use get_catalog to find the relevant pack and get_pack to confirm its metrics and coverage. Retrieve supported rows with get_data.

1. Choose UN population data for international projections or a compatible census series for local counts. Check scale, reference date, age groups and geography edition.
2. Keep one projection variant throughout and name it. Separate observed counts, estimates and projections in the output. Convert thousands to persons only with an explicit scale.
3. Show the source year for each point and flag changes in boundary or methodology before calculating growth. Never fill a skipped census with zero.

Cite the publisher, series or event ID, units where relevant and actual dates. Label substitutions and missing observations explicitly. If a limit or error prevents completion, report what was checked and what remains unresolved.
