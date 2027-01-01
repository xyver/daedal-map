---
name: find-map-boundaries
description: Retrieve supported GeoJSON boundaries, explore a bounding box and compare GIS layers, containment or overlap.
---

# Find map boundaries

Example request: "Which areas cover latitude 49.282 to 49.283 and longitude -123.121 to -123.120 in Vancouver, Canada?"

Use the daedalmap-geometry connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use the country-specific layer when available. Check that the requested date is supported before using historical results.

1. Check get_geography for layer coverage and edition. For a map view use resolve_bbox and optionally resolve_deep_bbox. Split antimeridian views at 180 degrees and keep the two denominators clear.
2. For a boundary confirm loc_id, then inspect get_shape availability before requesting include_polygon=true. Verify geometry type, edition and completeness. If unavailable or truncated, return the ID and limitation instead of inventing geometry.
3. Use compare_geographies for supported relationships. Identify the overlap denominator and flag overlapping polygons. A centroid may fall outside its polygon.

Keep the original input alongside the stable ID. Give the source edition when available and identify anything requiring verification. If a limit or error prevents completion, report what was checked and what remains unresolved.
