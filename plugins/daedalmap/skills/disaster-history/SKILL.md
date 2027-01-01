---
name: disaster-history
description: Investigate historical earthquakes, tsunamis, hurricanes, floods, wildfires and other recorded disasters by place or event.
---

# Disaster history

Example request: "How was the 2011 Tohoku earthquake linked to the tsunami? Separate the death tolls."

Use the daedalmap-research connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use get_catalog to find the relevant pack and get_pack to confirm its metrics and coverage. Retrieve supported rows with get_data.

1. Check actual observation coverage before reporting totals. Use get_data for candidate events and get_event for the selected event ID. Confirm date, location and event type.
2. Inspect linked records and truncation. Distinguish direct, related and combined losses. Never sum overlapping tolls. Attribute reported figures to the publisher and preserve uncertainty.
3. Separate a track position from landfall and one record from a seasonal total. A partial search cannot establish absence. Use historical results only, never as an emergency alert.

Cite the publisher, series or event ID, units where relevant and actual dates. Label substitutions and missing observations explicitly. If a limit or error prevents completion, report what was checked and what remains unresolved.
