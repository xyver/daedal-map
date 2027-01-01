---
name: sdg-progress
description: Track United Nations Sustainable Development Goal indicators and compare progress across countries or years.
---

# Sdg progress

Example request: "How did access to electricity change in Kenya and Ghana between 2010 and 2020?"

Use the daedalmap-research connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use get_catalog to find the relevant pack and get_pack to confirm its metrics and coverage. Retrieve supported rows with get_data.

1. Find the UN SDG series and confirm the indicator number, denominator and disaggregation. Keep national totals separate from urban, rural, age and sex breakdowns.
2. Retrieve comparable endpoints from the same series. For percentages show percentage-point change. Preserve reported estimate status, uncertainty and footnotes.
3. Identify missing endpoints. Only evaluate a target when the target value, direction and deadline are documented.

Cite the publisher, series or event ID, units where relevant and actual dates. Label substitutions and missing observations explicitly. If a limit or error prevents completion, report what was checked and what remains unresolved.
