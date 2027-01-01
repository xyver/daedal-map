---
name: convert-geographic-codes
description: Convert ISO, UN M49, FIPS, GEOID and other geographic codes or crosswalk DaedalMap IDs to Wikidata and Overture Maps.
---

# Convert geographic codes

Example request: "Find the Overture division for CAN-BC and check it in reverse."

Use the daedalmap-geometry connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use the country-specific layer when available. Check that the requested date is supported before using historical results.

1. Confirm country, geography level, edition and input system with identify_reference_system when unclear. Preserve codes as text. Use convert_reference for native identifiers.
2. For external IDs inspect list_bridges and get_bridge, then query_bridge in the supported directions. Check the reverse ID, relationship type, release and any one-to-many links.
3. For ZIP approximations use the Census ZCTA and get_loc_id_info to inspect county overlaps. Report area shares separately from population. Avoid selecting only the first county.

Keep the original input alongside the stable ID. Give the source edition when available and identify anything requiring verification. If a limit or error prevents completion, report what was checked and what remains unresolved.
