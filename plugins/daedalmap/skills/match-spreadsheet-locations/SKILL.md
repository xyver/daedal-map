---
name: match-spreadsheet-locations
description: Identify geographic columns in CSV or spreadsheet samples and match rows to stable place IDs for joins.
---

# Match spreadsheet locations

Example request: "Match county_fips values 06075 and 51059 to US counties. Keep my original codes."

Use the daedalmap-geometry connector for this workflow, including tools shared by both servers. Send only necessary public or non-sensitive inputs. Make calls sequentially. Use the country-specific layer when available. Check that the requested date is supported before using historical results.

1. Use identify_dataset_geography on headers and minimal non-sensitive samples. Check values against header hints, swapped axes, missing markers and lost zeros. Ask about competing plausible columns.
2. Use identify_reference_system for codes, then convert_reference, or resolve_point for coordinates. Confirm any padding or ambiguous match before applying it.
3. Return original row key, original value, loc_id, level, edition and match status. Retain unresolved rows. Check join cardinality and report duplicates before merging.

Keep the original input alongside the stable ID. Give the source edition when available and identify anything requiring verification. If a limit or error prevents completion, report what was checked and what remains unresolved.
