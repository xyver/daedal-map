# Interpreting US Census queries

## Geography and time

Check the query's warnings before plotting a series. The metric dates describe the source. An individual county or tract may have fewer observations. An edition change alone does not establish a change in territory.

* A `geography_discontinued` warning gives the last observed boundary year. Valdez-Cordova appears through 2019. Chugach and Copper River follow in 2020. The event date can differ from the last observed year.
* Hartford County appears through 2021. Its statistical crosswalk links to the Capitol, Naugatuck Valley and Northwest Hills planning regions. Summing their totals would include areas outside Hartford County. An overlap share is not a population weight.
* A documented transfer can change an area's footprint even when the identifier stays the same. On November 15, 2001, part of Boulder County went to Broomfield County. A Census 2000 baseline can therefore include a later event as comparison context. See [Census county changes](https://www.census.gov/programs-surveys/geography/technical-documentation/county-changes.2000.html).
* A tract review warning marks a decennial delineation cycle. An unknown material-change flag means that the result does not establish whether this particular tract changed. Consult the [Census tract relationship files](https://www.census.gov/geographies/reference-files/time-series/geo/relationship-files.html) before joining editions.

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
