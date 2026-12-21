# Interpreting US Census queries

## Runtime updates

The [USA geometry 1.4.7 release notes](https://www.daedalmap.com/geometry/USA/changelog) describe the 237,304 published tract links. The query service can change independently of the geometry and Census downloads. Use `get_geography(scope_id="USA")` to find the deployed `runtime_commit` and its `runtime_notes_url`. Older services may omit those fields.

### Connecticut point lookups

For a Global point in Connecticut, `country_loc_id` at Admin 2 identifies the USA unit containing that coordinate. Check for `mapping="point_containment"`. Hartford and Bristol share a Global county but fall in different planning regions. A result for one point cannot translate a county total.

For whole areas, use `get_loc_id_info` with `connection_family="global_country_admin"` to see measured overlaps. For a historical county, use `resolve_point` with `scope_id="USA"`, `family="administrative"` and an `as_of` date before 2022.

### Tract comparison follow-up

* A dated comparison can follow the 2000 → 2010 → 2020 Census links in either direction, including a tract compared with its own earlier edition. Elkhart County tract 25 in 2000 connects through tract 29 in 2010 to tract 29 in 2020. Each step has its own land shares. A path alone cannot establish overlap between the first and last footprints.
* Connecticut tract records flag unverified 2022 recodes. A matching tract number can hide a split. Check both shapes before joining.
* Undated comparisons identify historical shapes and suggest a date. A known retired GEOID without a date returns a suggested `as_of` value. An unknown code gets no historical suggestion.

### December 20, 2026 · build 76d69cec

* Linked 846 Connecticut tracts whose 2021 and 2022 footprints match exactly across the planning region change. Census queries warn about the change and preserve each observation’s original ID.
* Added dated conversions for retired tract GEOIDs, dated historical shape checks and direct comparisons between adjacent Census editions. Separate dates no longer imply coexistence.
* Labeled same-code land changes negligible when at least 99% of each edition’s land overlaps. This threshold says nothing about the share of residents affected.
* Added links to the pack release notes and country history in geography discovery.

## Geography and time

Check the query's warnings before plotting a series. The metric dates describe the source. An individual county or tract may have fewer observations. An edition change alone does not establish a change in territory.

* A `geography_discontinued` warning gives the last observed boundary year. Valdez-Cordova appears through 2019. Chugach and Copper River follow in 2020. The event date can differ from the last observed year.
* Hartford County appears through 2021. Its statistical crosswalk links to the Capitol, Naugatuck Valley and Northwest Hills planning regions. Summing their totals would include areas outside Hartford County. An overlap share is not a population weight.
* A documented transfer can change an area's footprint even when the identifier stays the same. On November 15, 2001, part of Boulder County went to Broomfield County. A Census 2000 baseline can therefore include a later event as comparison context. See [Census county changes](https://www.census.gov/programs-surveys/geography/technical-documentation/county-changes.2000.html).
* With tract evidence installed, get_loc_id_info reports the contributing tracts and the receiving tracts for each decennial transition. The Census response distinguishes a retained land footprint, measured differences, new codes and discontinued codes. Tiny discrepancies can reflect map revisions. If evidence is unavailable the review warning remains. Consult the [Census tract relationship files](https://www.census.gov/geographies/reference-files/time-series/geo/relationship-files.html) before joining editions.

## Survey conventions

The standard ACS one-year series omits 2020. An ACS five-year period that includes 2020 is a separate product. The summary sources have one row per table. Join compatible rows by location, period and boundary edition. A null in another table's column does not mean zero.

For ACS B19013, a top-coded median household income of 250001 represents **$250,000 or more**. The query preserves the original number for compatibility and adds a lower bound in `row_annotations`. Exclude those values from exact rankings and arithmetic. A missing margin of error does not imply precision.

### Loving County source check

For county GEOID `0500000US48301`, the 2020-2024 [B19013 household income table](https://www2.census.gov/programs-surveys/acs/summary_file/2024/table-based-SF/data/5YRData/acsdt5y2024-b19013.dat) reports $51,250 +/- $617. The [B01003 population table](https://www2.census.gov/programs-surveys/acs/summary_file/2024/table-based-SF/data/5YRData/acsdt5y2024-b01003.dat) reports 33 +/- 30 people. Both figures are survey estimates with 90% margins of error. Neither identifies how many households responded. These rows cannot explain the size of the income margin.

As of December 20, 2026, the [official 2025 ACS schedule](https://www.census.gov/programs-surveys/acs/news/data-releases/2025/release-schedule.html) lists the five-year release date as TBD.

### Missing ACS medians

Loving County's 2021 and 2022 five-year B19013 releases include the county but mark its median as non-computable. The margin of error has insufficient sample observations. A query for a single county or tract can report these source annotations even when the corresponding numeric rows were omitted. The check applies to complete ACS summary results without comparison filters. See the [Census annotation definitions](https://www.census.gov/data/developers/data-sets/acs-1year/notes-on-acs-estimate-and-annotation-values.html).

## Joining US layers

* County and tract data cannot directly answer a question about a tribal area, ZIP area, municipality, metro area or school district. Inspect the proposed counties with `get_loc_id_info` and `connection_family=admin_2`. Even a full overlap of ZIP 33139 with Miami-Dade County does not make the county total a ZIP total.
* Official CEJST designations use 2010 tracts. The 2020 tract estimates are analytical allocations. The CEQ did not designate those 2020 tracts.
* The selected protected-area layer contains original proclaimed national forest and national grassland boundaries. An empty result at Old Faithful says nothing about National Park Service coverage.
* The NWS archive checks native polygons and direct county and public forecast-zone targets for point queries. When the result reports `current_boundary_comparison`, historical coverage remains uncertain. Set `spatial_mode=overlap` for native polygons only.

## Following an area across a tract split

Use the local Research MCP with a USA geometry edition that includes the Census relationship files. Call `compare_tracts` with a county or tract. Use boundary editions for these arguments. Keep survey period dates in the data query.

```json
{"loc_id":"USA-IN-039-000800","from_year":2000,"to_year":2020}
```

Elkhart County, Indiana, tract 8 links to 8.01 and 8.02 in 2010. By 2020 the group contains 8.01, 8.03 and 8.04. Query the ACS five-year B17001 table for the old tract and the three later tracts. For the 2009 survey release the source uses 2000 boundaries. The 2024 release uses 2024 boundaries, so verify the later footprint separately.

| ACS period | People below poverty | Population with poverty status determined | Estimated rate |
| --- | ---: | ---: | ---: |
| 2005-2009 | 1,317 | 12,171 | 10.8% |
| 2020-2024 | 960 | 13,203 | 7.3% |

Each rate divides the sum of `B17001_E002_value` by the sum of `B17001_E001_value` from `usa_census_acs5_tract_b17001`. The union of the three 2024 shapes differs from the 2000 shape by approximately 27 square meters across 158 square kilometers in EPSG:5070. These are descriptive estimates. Test sampling uncertainty before drawing a conclusion about the change.

For the whole county, replace the tract ID with `USA-IN-039`. With all positive land links included, the 28 original and 45 later county tracts form nine connected groups. Two extend outside the county. Check those additional members before comparing group totals. Increasing `min_share` to 0.001 or 0.01 produces 17 or 23 groups respectively by excluding some small overlaps. These are sensitivity checks. Groups with omitted links should not be treated as identical areas.

Census tracts approximate neighborhood scale. Block groups subdivide tracts and can support finer ACS five-year comparisons. Blocks are smaller and have limited decennial measures. Cities and named neighborhoods can cross all three statistical geographies.

## Following tract codes across editions

For a retired GEOID, supply the observation date to convert_reference. For example, 18039002200 on 2015-01-01 resolves to USA-IN-039-002200. A query for 2024 must use the later edition's identifiers.

When comparing two tracts, use left_as_of and right_as_of for their respective observation dates. The different_reference_dates result makes no assertion of coexistence. A tract_relationship can describe a link between editions even when spatial_relation is not_evaluated. The two land shares use the old and new footprints as their respective denominators. The negligible_land_change label requires at least 99% of each footprint to overlap under the same code. Even a small change in area can affect many residents.

Connecticut replaced counties with planning regions in 2022. A tract_recode links a 2021 ID to a 2022 ID only when the selected geometry hashes match uniquely in both editions and the tract numbers agree. For example, USA-CT-003-502100 links to USA-CT-110-502100. Query both IDs for a series that crosses this transition. Retain the observation's original ID and edition. A missing link leaves comparability unresolved.
