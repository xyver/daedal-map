"""Shared response semantics for bounded climate providers."""


def page_bounds(payload):
    limit, offset = payload.get("limit", 100), payload.get("offset", 0)
    if type(limit) is not int or not 1 <= limit <= 500:
        raise ValueError("limit must be an integer from 1 to 500.")
    if type(offset) is not int or not 0 <= offset <= 10000:
        raise ValueError("offset must be an integer from 0 to 10000.")
    return offset, limit


def page(result, rows, offset, limit):
    # Stable provider order. Budget checks always apply to the entire request.
    selected = rows[offset:offset+limit]
    end = offset + len(selected)
    more = end < len(rows)
    if more and end > 10000:
        raise ValueError("Too many results to page. Select one location, one metric and one year.")
    result["provenance"]["last_observation_in_result"] = max(
        (row["time"] for row in rows if any(row.get(key) is not None for key in row["valid_area_fraction"])),
        default=None)
    result.update(delivery="remote", bridge_type="remote_data", query_mode="remote_fetch", limit=limit,
                  execution_type="remote_fetch", result_kind="rows", item_count=len(selected), total_items=len(rows),
                  rows=selected, row_count=len(selected), offset=offset,
                  total_rows=len(rows), truncated=more, next_offset=end if more else None)
    if selected:
        message = ("DaedalMap retrieved and area-weighted the data. Use rows by loc_id and period. "
                   "Check provenance.units and valid_area_fraction for each metric.")
        if more:
            message += f" Repeat get_data with offset={end} for the next page."
        result["guidance"] = dict(action="use_rows", message=message)
    elif rows:
        result["guidance"] = dict(action="review_selection", message="Offset is past the last row. Omit offset to start again.")
    counts = result["provenance"]["cells_by_place"]
    single = list(dict.fromkeys(row["loc_id"] for row in selected if counts[row["loc_id"]] == 1))
    if single:
        result.setdefault("warnings", []).append(dict(
            code="single_grid_cell", region_ids=single,
            message="Each listed place overlaps only one provider grid cell. Its value represents that cell. "
                    "Even 100% valid area coverage cannot resolve variation within the cell.",
        ))
    return result


BRIDGE_LABEL = "Remote Data Bridge"
WEIGHTING = "Valid intersection area over the full boundary, including water. No land mask."
RESULTS = {
    "remote_fetch": "Finished observations by requested loc_id and period. Inspect valid_area_fraction per metric.",
    "remote_handoff": "An upstream request plan with no observations. Use the provider and crosswalk to finish the calculation.",
}


def describe(row, *, tags, related, release, checked, max_regions, max_months, max_metrics,
             order, narrow, temporal, aliases, per_request=None):
    """Annotate an admitted provider row. Operator access policy remains independent."""
    access = row["remote_access"]
    sample = row["quick_start"]["first_query_template"]
    spines = row["geographic_coverage"]["indexed_spines"]
    levels = sorted({level for s in spines for level in s["admin_levels"]})
    row.update(category="climate", topic_tags=tags, keywords=tags, delivery="remote",
               bridge_type="remote_data", execution_type="remote_fetch", access_label=BRIDGE_LABEL, geographic_levels=levels,
               scopes=list(dict.fromkeys(s["scope"] for s in spines)),
               purpose=access["summary"], source_release=release, recommended_tool="get_data",
               runtime_status="configured", provider_status="checked_on_request",
               related_bridges=[related], example_queries=[sample])
    access.update(loc_id_coverage=spines, max_regions=max_regions, max_months=max_months,
                  max_metrics=max_metrics, results=access.get("results", RESULTS),
                  metric_coverage_checked=checked, source_release=release,
                  spatial_aggregation=WEIGHTING, temporal_aggregation=temporal,
                  valid_area_fraction="Share of full boundary area with valid values for this period and metric.",
                  geographic_methods=["direct", "verified_alias"] if aliases else ["direct"],
                  descendants=False, lookup="Check the selected source crosswalk for the ID and boundary edition. "
                  "A missing binding requires a crosswalk. Coverage does not guarantee observations.",
                  limits=dict(max_regions=max_regions, max_months=max_months, max_metrics=max_metrics,
                              max_rows=500, runtime_max_rows=500, default_rows=100, max_offset=10000, row_order=order,
                              max_requests=access["direct_requests"], max_values=access["direct_values"],
                              **({"max_values_per_request": per_request} if per_request else {}),
                              handoff=narrow, pagination="Repeat the same selection with next_offset as offset. "
                              "Row limits do not reduce upstream work."))
    row["description"] += (" DaedalMap retrieves and area-weights queries within the provider limits. "
                           "For larger queries, follow next_step at the provider or narrow the selection. "
                           "Reducing the row limit does not reduce provider work.")
    return row


def handoff_result(result, payload, example):
    if payload.get("offset", 0):
        raise ValueError(f"An upstream plan has no pages. Omit offset and try get_data with {example}.")
    result.update(rows=[], row_count=0, truncated=False, next_offset=None, offset=0,
                  delivery="remote", bridge_type="remote_data", execution_type="remote_fetch")
    result["guidance"]["message"] = "No observations retrieved. " + result["guidance"]["message"]
    result["guidance"]["example_query"] = example
    result["guidance"]["example_note"] = "Small example only. Check the place, period and metric before using it."
    return result
