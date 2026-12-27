# Event exploration review · 27 December 2026

The numbers follow the external review. Checks use the local 1.2.2 release. Live acceptance of the runtime changes is pending.

1. **Inclusive end date — tested.** The Turkey M7.8 and Joplin tornado both appear on same-day searches. A date end includes the last microsecond of the UTC day. Explicit midnight remains an instant.
2. **Offsets — tested.** Turkey 04:00–05:00 +03:00 and 01:00–02:00 UTC return the same mainshock. Compare instants after conversion, including across New Year.
3. **Long searches — changed.** Return the stored timestamp even when filtering on year. Never invent a timestamp for a row missing one.
4. **Approximate dates — tested.** Krakatau on 17 March 1930 carries day precision. Midnight is a sorting anchor.
5. **Storm time and place - audited.** In 5,949 of 13,251 storms the representative location differs from the start point. Milton began October 4 at 18:00 UTC. Its first track point on land at the displayed location was October 10 at 03:00 UTC. Keep start, geographic anchor and timed observations separate. Expose anchor time only when supported.
6. **Missing tolls - linkage gap confirmed.** The four ComCat records lack the corresponding NOAA IDs. NOAA reports Haiyuan (3165) 235,502, Kantō (3227) 105,385, Messina (2846) 78,000 direct and 80,000 combined, and Peru (4531) 66,794. Direct and combined estimates agree for the other three. The importer requires matching coordinates and magnitude and times within 0.1 seconds. These events differ by 0.55-3.42 seconds and 9-34.3 km. See the reconciliation checks below.
7. **Category order - tested.** Source metadata defines ascending labels for comparisons, sorting and discovery. TS ranks below Cat1 through Cat5. Unknown labels retain their original values and sort last.
8. **Category versus wind - explained in packaged tracks.** All 13,251 summaries match track start, peak selected wind and peak nonnegative USA_SSHS. Of 2,834 TS labels, 72 reach at least 64 knots. In 56 cases U.S. winds stayed below 64 knots. In 16 the peak U.S. winds were extratropical. Preserve category, agency and phase separately. The original IBTrACS CSV was not independently checked.
9. **Historical tolls - uncertainty and source revision.** [NOAA 415](https://www.ngdc.noaa.gov/hazel/hazard-service/api/v1/earthquakes/415) gives 8,000 or 80,000 as alternatives for Syria. For Sicily, [January 9](https://www.ngdc.noaa.gov/hazel/hazard-service/api/v1/earthquakes/1129) retains 60,000. [January 11](https://www.ngdc.noaa.gov/hazel/hazard-service/api/v1/earthquakes/10630) now lists 54,000, down from 60,000 in the snapshot. Both reference an account covering the sequence. Keep separate events and flag overlapping estimates. Source refresh pending.
10. **Unknown tornado strengths — changed.** 1,546 event ratings use −9. Keep the raw sentinel separate and sort unknowns last.
11. **Shaking maps — local test passed.** Northridge has seven bands. An uncached hosted path must query storage. Test with the deployed runtime before closing.
12. **Availability — changed.** Check the requested footprint separately from general geometry. Verify Chile 1960 after deployment.
13. **Hurricane example — corrected.** Milton's data identifier is 2024279N21265.
14. **Year filters — tested.** For tornadoes, filters.time.year, filters.year and filters.equals.year select 2011. Annual sources warn on finer date requests.
15. **Event type — changed.** Correct the singular fallback for tornadoes and volcanoes.
16. **Global wildfire ranking — passed locally.** A worldwide descending top ten on reported_area_ha from 2000 through 2026 succeeded. The original rejected request is unavailable. Confirm the same call after deployment.

Run the event tests with DISASTER_RELEASE_QA=1 and DATA_ROOT pointing to the assembled release. Use tests/test_disaster_review_time.py and tests/test_disaster_result_contract.py. The cloud-path fixture in tests/test_disaster_indexed_queries.py uses local Parquet files behind the URI resolver.

## Reconciliation checks for the next data build

- Account for each source record by stable ID. Of 6,627 NOAA earthquakes, 2,583 are represented directly, 2,305 linked and 1,739 unrepresented. The last group includes 559 with direct deaths and 494 with combined deaths. These sets overlap.
- Screen candidates using time precision, distance, magnitude and uniqueness in both directions. A diagnostic screen within 10 seconds, approximately 50 km and 0.5 magnitude found 499 candidate links including 214 with direct deaths. All four examples passed. Review candidates before merging. These thresholds are exploratory.
- Keep source IDs, revisions, narrative evidence and impact scope. Of 583 linked earthquake and tsunami pairs with both totals, 572 agree and 11 disagree. Never add linked combined totals automatically.
- For new sources, declare disaster_results.measures by physical column with either an ascending order of labels or a numeric missing sentinel. Preserve raw unknowns and test discovery, comparisons and ranking against the same declaration.

## Value states and reconciliation

- Numeric zero is a value within the stated scope. A codebook can define code 0 as unknown, as it does for tsunami cause.
- Read value_states on each row for unknown (explicit source marker) or missing (no supplied value in this projection). Unrequested fields have no implied state. An old null without evidence of a marker remains missing.
- Numeric unknown markers remain available as source_<field>. Declare value_state_columns in disaster_results to carry reported, unknown or missing alongside normalized measures. Reported requires a value. The other two require null. Preserve this distinction before converting source strings to numbers.
- The reproducible 10-second, 50-km, 0.5-magnitude screen accounts for 6,627 NOAA records. Of these, 4,888 are represented, 507 lack sufficient evidence, 732 have no match under these limits, two are ambiguous and 498 need review. This supersedes the approximate 499 count above. Of the 498, 214 report direct deaths. NOAA 3095 reports six direct and three combined and is blocked.
- The review queue includes all four cases from item 6. NOAA clocks are unzoned. Require separate evidence, clock review and matching input hashes before proposing a link. Proposals only fill missing values in the same scope. No data has been promoted.

## Comparing estimates across disaster types

1. Use get_pack to check estimate_fields and the primary selection policy. The primary metric remains numeric and is the default for ranking. A source without reviewed comparable estimates may have no range fields.
2. For a field such as reported_deaths, filter reported_deaths_max > 220000 if any numeric estimate must exceed 220,000. Use reported_deaths_min > 220000 if every numeric estimate must exceed it. Use >= for inclusive thresholds.
3. Read the field's _status (single, agreed, conflicting, unknown or missing) and _source_count (distinct sources giving a number). Display conflicting bounds as a range of published estimates. A range is neither a confidence interval nor evidence that intermediate values were reported.
4. Use get_event with include=["estimates"] for source values, citations and approximation flags. Preserve zero, unknown and missing independently of agreement. Never average reports or add combined and direct impacts.
5. Builders use declare_estimates and summarize only after confirming event identity, scope, units, source revisions and comparability. Different storm phases, measurement methods and overlapping casualty definitions must remain separate. Haiyuan is pending scope review.

## December 27 follow-up on event dates

For event sources with start and end timestamps, filters.time now matches any recorded overlap with the UTC window by default. For example, {"time":{"year":2022}} includes eruptions already underway and those continuing into 2023. To count new events use {"time":{"year":2022,"match":"start"}}. A literal filters.equals.year selects stored years. Annual aggregate tables retain their published definitions. An event can match multiple years, so deduplicate by event ID before adding annual results.

A missing end falls back to the start. A regional association applies to the whole event and does not establish when a storm passed a place or peaked. Check timed observations for that. Year-only and month-only anchors cannot establish precise days.

Local checks against the seven assembled packs returned 90 eruption records overlapping 2022 and 39 starting that year. The overlap includes Hunga Tonga and finds Milton during October 9–10, 2024. Comparing reported storm wind across agencies requires compatible averaging periods and methods. Relationship lists are incomplete and casualty totals must stay with their reported event and scope.
