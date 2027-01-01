# DaedalMap - Geographic Data & GIS

Match names, codes and coordinates to stable geographic IDs, then use those IDs to connect published statistics and boundaries. This Claude plugin includes ten skills and two read-only remote MCP connectors operated by DaedalMap.

## Try it

Once the marketplace is published, install it in Claude Code 2.1.275 or later with

```text
/plugin install daedalmap --marketplace xyver/daedal-map
```

Load the local plugin from the repository root with `claude --plugin-dir ./plugins/daedalmap`. Review the requested connections and enable the servers you need. No DaedalMap account, API key or local server is required. Internet access is required.

Try `/daedalmap:compare-countries Compare Brazil and Italy in 2020 by GDP in current US dollars. Show the World Bank series and both IDs.`

For a join across both connectors, ask Claude to identify UN codes 076 and 380 in a sample table, then use the matched IDs to compare population in 2020. Check for Brazil and Italy in that order. Keep the original codes as text.

| Skill | Example question |
| --- | --- |
| compare-countries | How did GDP per person change in Ghana and Kenya between 2010 and 2020? |
| sdg-progress | Compare national access to electricity in those countries using UN SDG data. |
| population-trends | Compare Japan and Nigeria in 2000 and 2050. Which numbers are projections? |
| disaster-history | How are the 2011 Tohoku earthquake and tsunami records linked? |
| climate-history | What was the mean temperature in Paris in August 2003? |
| currency-trends | What USD to JPY reference rate was available on Sunday, January 5, 2020? |
| match-spreadsheet-locations | Which counties match county_fips values 06075 and 51059? |
| convert-geographic-codes | Check the Overture Maps link for British Columbia, CAN-BC, in both directions. |
| find-map-boundaries | Retrieve the San Francisco County boundary and its edition if available. |
| identify-location | Which administrative areas contain 39.7392, -104.9903? |

## Connections and privacy

- Research uses https://app.daedalmap.com/mcp/free/research for place identification, published data and historical events.
- Geometry uses https://app.daedalmap.com/mcp/free/geometry for matching, crosswalks and supported boundaries.

Tool arguments go to DaedalMap. These may include coordinates, names, dates, codes and sample values. Use public locations and small, non-sensitive samples. The connectors have no independent file access. Selected requests can send relevant query parameters to external data providers such as NASA POWER and Frankfurter. The plugin includes no local scripts or hooks.

## Interpreting results

Send one request at a time. Direct Research queries support up to 100 rows. Some datasets provide links or retrieval plans. Check actual observation dates before interpreting missing events or comparing years. Historical coverage and free polygons vary by layer. Territory outlines can overlap, and some separately administered cities can match neighbouring districts. Verify flagged results before joining statistics.

The MIT license covers the plugin files. Source licenses and attribution requirements apply separately to retrieved data.

[Documentation](https://www.daedalmap.com/agents) | [Privacy](https://www.daedalmap.com/privacy) | [Support](https://www.daedalmap.com/support) | [Terms](https://www.daedalmap.com/terms)
