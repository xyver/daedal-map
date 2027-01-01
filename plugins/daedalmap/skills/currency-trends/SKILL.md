---
name: currency-trends
description: Find historical exchange rates and compare currency trends across business days, weekends and holidays.
---

# Currency trends

Example request: "Compare USD to JPY on 2020-01-03 and 2020-01-05. What dates supplied the rates?"

Use the daedalmap-research connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use get_catalog to find the relevant pack and get_pack to confirm its metrics and coverage. Retrieve supported rows with get_data.

1. Confirm the base and quote currencies and check support. Express each result as quote units per one base unit.
2. For exact dates leave missing rates blank. When an earlier rate is allowed, show requested date, actual date and age side by side. Never substitute a later date or silently duplicate a holiday observation.
3. Calculate change only on comparable quotes with distinct observation dates and a nonzero starting rate. Give the formula and provider. These are historical reference rates.

Cite the publisher, series or event ID, units where relevant and actual dates. Label substitutions and missing observations explicitly. If a limit or error prevents completion, report what was checked and what remains unresolved.
