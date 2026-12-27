# Find and map a disaster event

Use the data endpoint. Ask `get_tool_help` for the `disasters` topic or for `tool_name="get_event"` to see the options on your endpoint.

1. Find the pack with `get_catalog` and inspect its sources, fields and coverage with `get_pack`.
2. In `get_data`, select one event source, a measurement such as magnitude, and a narrow time or region filter. Requesting only `event_count` gives totals. Choose a row and keep its exact `event_id` together with the result’s `source_id` and `pack_id`.
3. Call `get_event` with those three identifiers for the core facts. Add only the sections you need.

| Question | What to request |
|---|---|
| Which places were affected? | `include=["affected_places"]`. Use `country_summary` for overall counts. For one country, set `affected_country` to its ISO3 code and follow `next_offset` with `affected_places_offset` until null. |
| Which events are linked? | `include=["relationships"]`. Start at depth 1. |
| What observations are available? | `include=["observations"]`. Check the kind, source and truncation flag. |
| Where was the event? | `include=["geometry"]` with `geometry_mode="current"` for a representative location or shape. Use `timeline` for progression where supported. |
| Which map layers can I use? | `include=["geometry"]` with `geometry_mode="footprint_summary"`. |
| What is the boundary of an affected place? | Pass its geographic `loc_id` to `get_shape`. Set `include_polygon=true` for coordinates. |

## Event dates and locations

Use `filters.time.year` for a year. To include an entire UTC day, set both `filters.time.start` and `filters.time.end` to the same date, such as `2023-02-06`. Explicit times are inclusive instants. For example, `2023-02-06T04:00:00+03:00` means `2023-02-06T01:00:00Z`. Check `filters_applied.time` for the normalized window. Events near New Year may fall in a different UTC year than their local year.

Check `time_precision` before interpreting a midnight timestamp. An event known only to the day has no known hour. Annual summaries cover whole years. For storms, a track start and a representative location can describe different points along the track. Use observations for time and position pairs. For example, use `2024279N21265` for Milton in the hurricanes source.

## Example using an earthquake

Start with these `get_event` arguments on a release with shaking bands.

```json
{"pack_id":"earthquakes","source_id":"earthquakes_events","event_id":"usgs_comcat:ci3144585","include":["geometry"],"geometry_mode":"footprint_summary"}
```

Read `geometry.layers`. Each earthquake band gives the modeled area in km² from `mmi_floor` up to, but excluding, `mmi_upper_exclusive` on the Modified Mercalli Intensity scale. For example, band 6 means shaking from 6 to below 7. It does not establish observed damage. Other footprint methods may overlap, so avoid summing them.

Check the pack's access terms and `geometry.map_hint`. A representative point can exist without a shaking map. Request `footprint_summary` and check `available.footprint` for that selection. A pack can allow summaries and server-rendered maps while restricting client geometry and downloads.

For a map, copy one returned `basis` into `footprint_basis`.

```json
{"pack_id":"earthquakes","source_id":"earthquakes_events","event_id":"usgs_comcat:ci3144585","include":["geometry"],"geometry_mode":"footprint","footprint_basis":"modeled_mmi_floor_6"}
```

Read GeoJSON from `geometry.geometry` in the structured result. Omitting the selector requests all available layers up to the feature limit. Even one layer can be large. Check `geometry.truncated`. Omit `limit` for the endpoint default. If a summary is truncated, increase the limit within the endpoint cap.

For tsunamis, omit `footprint_basis`. The summary counts returned runup observations. The map shows recorded points, which do not establish the extent of flooding. A result of `kind="none"` means the requested footprint is unavailable. It does not mean there was no impact.

## Ranking events across disaster packs

Use `get_data` with a time range, one numeric measure, a sort on that measure and a limit of 10 or fewer. Use `desc` for the largest values or `asc` for the smallest. Ties use ascending event ID. This example ranks earthquakes by deaths reported in the earthquake source.

```json
{"pack_id":"earthquakes","source_id":"earthquakes_events","metrics":["reported_deaths"],"filters":{"time":{"year_start":2000,"year_end":2026}},"sort":[{"field":"reported_deaths","direction":"desc"}],"limit":10}
```

Missing reports can leave events out of a ranking. A linked tsunami may report deaths that overlap with earthquake impacts. Avoid adding the two tolls. For an over-broad query, split the period into non-overlapping windows, keep the same sort and limit, then rank the combined results. A magnitude threshold changes the question.

For U.S. tornadoes, parent event counts can include descendants while deaths, injuries and maximum scale reflect direct assignments. Use state segment fields for state impacts. For a national total, count each physical tornado once. A zero on a parent row cannot establish zero casualties.

For tsunami causes, `cause_label` accompanies known NOAA codes. Code 3 means earthquake and landslide. Code 8 means landslide. Height queries include the available runup count. Zero catalogued runups trigger a warning. Canadian wildfire rows retain the original CNFDB cause code and include a label for documented codes. Missing impact reports are unknown. Check the source and geographic scope before combining rows.

## Adding a disaster source

Define `disaster_results` version 1 in source metadata with the matching `source_id`. Use `scopes` to classify every aggregate metric, `codes` to map documented values to separate label fields, and `evidence` to pair a measurement with its observation count and warning. Use empty objects where a section does not apply. Keep original values intact. The shared definitions in `contracts/disaster_results.py` support older packs.

Run `validate_source` against the actual Parquet columns before packaging. For release checks, set `DATA_ROOT` to the assembled release and `DISASTER_RELEASE_QA=1`, then run `python -m pytest tests/test_disaster_result_contract.py`. The 1.2.2 examples check the original source values and the warnings together. Review any changed source values before updating those expectations.
