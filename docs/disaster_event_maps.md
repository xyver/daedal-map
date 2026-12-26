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

## Example using an earthquake

Start with these `get_event` arguments on a release with shaking bands.

```json
{"pack_id":"earthquakes","source_id":"earthquakes_events","event_id":"usgs_comcat:ci3144585","include":["geometry"],"geometry_mode":"footprint_summary"}
```

Read `geometry.layers`. Each earthquake band gives the modeled area in km² from `mmi_floor` up to, but excluding, `mmi_upper_exclusive` on the Modified Mercalli Intensity scale. For example, band 6 means shaking from 6 to below 7. It does not establish observed damage. Other footprint methods may overlap, so avoid summing them.

Check the pack?s access terms and `geometry.map_hint`. A pack can allow summaries and server-rendered maps while restricting client geometry and downloads.

For a map, copy one returned `basis` into `footprint_basis`.

```json
{"pack_id":"earthquakes","source_id":"earthquakes_events","event_id":"usgs_comcat:ci3144585","include":["geometry"],"geometry_mode":"footprint","footprint_basis":"modeled_mmi_floor_6"}
```

Read GeoJSON from `geometry.geometry` in the structured result. Omitting the selector requests all available layers up to the feature limit. Even one layer can be large. Check `geometry.truncated`. Omit `limit` for the endpoint default. If a summary is truncated, increase the limit within the endpoint cap.

For tsunamis, omit `footprint_basis`. The summary counts returned runup observations. The map shows recorded points, which do not establish the extent of flooding. A result of `kind="none"` means the requested footprint is unavailable. It does not mean there was no impact.
