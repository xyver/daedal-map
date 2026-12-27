# Event exploration review · 27 December 2026

The numbers follow the external review. Checks use the local 1.2.2 release. Live acceptance of the runtime changes is pending.

1. **Inclusive end date — tested.** The Turkey M7.8 and Joplin tornado both appear on same-day searches. A date end includes the last microsecond of the UTC day. Explicit midnight remains an instant.
2. **Offsets — tested.** Turkey 04:00–05:00 +03:00 and 01:00–02:00 UTC return the same mainshock. Compare instants after conversion, including across New Year.
3. **Long searches — changed.** Return the stored timestamp even when filtering on year. Never invent a timestamp for a row missing one.
4. **Approximate dates — tested.** Krakatau on 17 March 1930 carries day precision. Midnight is a sorting anchor.
5. **Storm time and place — clarified.** The first track time and geographic anchor may differ. Use timed observations for location-specific questions.
6. **Missing tolls — open.** Both reported death fields are null for ComCat iscgem912687, iscgem911526, iscgem16958009 and iscgem796163. Check original reports and event links before adding values. Distinguish direct and combined tolls.
7. **Category order — tested.** Sort TS below Cat1 through Cat5. A Cat5 lower bound excludes TS.
8. **Category versus wind — open.** The pack contains TS records with maximum winds up to 115 knots. Audit agency, averaging period, storm phase and observation time before deriving a new category. Use max_wind_kt for wind ranking.
9. **Historical tolls — open.** Syria 1157 has 8,000 direct and 80,000 combined. NOAA 10630 and 1129 each show 60,000 in January 1693. Verify whether the source reports a shared sequence total. Do not sum automatically.
10. **Unknown tornado strengths — changed.** 1,546 event ratings use −9. Keep the raw sentinel separate and sort unknowns last.
11. **Shaking maps — local test passed.** Northridge has seven bands. An uncached hosted path must query storage. Test with the deployed runtime before closing.
12. **Availability — changed.** Check the requested footprint separately from general geometry. Verify Chile 1960 after deployment.
13. **Hurricane example — corrected.** Milton's data identifier is 2024279N21265.
14. **Year filters — tested.** For tornadoes, filters.time.year, filters.year and filters.equals.year select 2011. Annual sources warn on finer date requests.
15. **Event type — changed.** Correct the singular fallback for tornadoes and volcanoes.
16. **Global wildfire ranking — passed locally.** A worldwide descending top ten on reported_area_ha from 2000 through 2026 succeeded. The original rejected request is unavailable. Confirm the same call after deployment.

Run the event tests with DISASTER_RELEASE_QA=1 and DATA_ROOT pointing to the assembled release. Use tests/test_disaster_review_time.py and tests/test_disaster_result_contract.py. The cloud-path fixture in tests/test_disaster_indexed_queries.py uses local Parquet files behind the URI resolver.
