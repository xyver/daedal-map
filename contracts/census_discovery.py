"""Discovery vocabulary and source context for published census packs."""

import re


PACK_ID = "usa_census"


def statcan_metadata(metadata):
    """Describe the actual projection while keeping stable source IDs and official titles."""
    result = dict(metadata)
    metrics = result.get("metrics") or {}
    if not isinstance(metrics, dict):
        return result
    result["metrics"] = {
        key: {**record, "unit": "constant 2020 dollars (CAD)"}
        if isinstance(record, dict) and record.get("unit") == "CAD 2020" else record
        for key, record in metrics.items()
    }
    match = re.search(r"on (\d{4}) boundaries\.$", result.get("description") or "")
    if match:
        result.setdefault("geometry_source_year", int(match[1]))
    if "comparison_population_2016" in metrics and "population" not in metrics:
        result.setdefault("publisher_title", result.get("source_name"))
        result["source_name"] = "2016 comparison population and 2016-2021 change | " + str(result.get("geographic_level") or "")
    return result


# Broad sectors use the first code of a combined range and four filler
# characters in the county CBP files (e.g. 31-33 manufacturing).
CBP_SECTORS = {
    "11": "Agriculture, forestry, fishing and hunting",
    "21": "Mining, quarrying, and oil and gas extraction",
    "22": "Utilities", "23": "Construction", "31": "Manufacturing",
    "42": "Wholesale trade", "44": "Retail trade", "48": "Transportation and warehousing",
    "51": "Information", "52": "Finance and insurance", "53": "Real estate and rental and leasing",
    "54": "Professional, scientific and technical services", "55": "Management of companies and enterprises",
    "56": "Administrative and support and waste management and remediation services",
    "61": "Educational services", "62": "Health care and social assistance",
    "71": "Arts, entertainment and recreation", "72": "Accommodation and food services",
    "81": "Other services except public administration", "99": "Industries not classified",
}
ACS_GAP = "The Census Bureau did not release standard 2020 ACS 1-year estimates. Experimental estimates are excluded."
SF2000 = {f"usa_census_2000_{table}_{level}" for table in ("sf1", "sfia") for level in ("county", "tract")}
PRODUCTS = {
    "2000": "Census 2000 population and housing counts. Use population or its original field value.",
    "acs1": "ACS 1-year estimates for eligible counties and county equivalents. " + ACS_GAP,
    "acs5": "ACS 5-year estimates for counties, county equivalents and census tracts in this pack. Adjacent periods overlap.",
    "decennial": "Decennial PL 94-171 population counts for the listed geography and census year.",
    "cre": "Community Resilience Estimates. The assessed population varies with source coverage.",
}
TOPICS = {
    "Population": ("population", ("acs5_tract_summary", "population"), "population count; demographics"),
    "Age and sex": ("median age", ("acs5_tract_b01002", "B01002_E001_value"), "age distribution, sex by age"),
    "Hispanic or Latino origin": ("Hispanic origin", ("acs5_tract_b03003", "B03003_E003_value"), "ethnicity; Latino"),
    "Commuting": ("commuting", ("acs5_tract_b08301", "B08301_E001_value"), "transportation to work; travel mode"),
    "Households": ("household type", ("acs5_tract_b11001", "B11001_E001_value"), "families; household size"),
    "Education": ("education", ("acs5_tract_b15003", "B15003_E022_value"), "educational attainment; degrees"),
    "Income and inequality": ("household income", ("acs5_tract_summary", "median_household_income"), "per capita income; Gini"),
    "Poverty": ("poverty", ("acs5_tract_b17001", "B17001_E002_value"), "below poverty level"),
    "Employment": ("unemployment", ("acs5_tract_b23025", "B23025_E005_value"), "labor force; employment status"),
    "Housing": ("housing", ("acs5_tract_summary", "housing_units"), "occupancy; vacancy; homeownership; rent; home value"),
    "Health insurance": ("health insurance", ("acs5_tract_b27001", "B27001_E001_value"), "insured; uninsured"),
    "Community resilience": ("resilience", ("cre_tract", "PRED3_PE_value"), "risk factors; social vulnerability"),
}
ALIASES = {
    "education": ("educational attainment", "education"),
    "commute": ("commuting", "transportation to work", "means of transportation"),
    "travel mode": ("means of transportation",),
    "homeownership": ("homeownership", "owner occupied"),
    "rent burden": ("rent burden", "gross rent as a share", "gross rent as a percentage"),
    "unemployment": ("unemployment", "unemployed"),
    "uninsured": ("uninsured", "no health insurance", "without health insurance"),
    "bachelor": ("bachelor", "bachelor s"),
    "vacancy": ("vacancy", "vacant"),
}


def source_context(entry):
    """Distinguish row boundary edition, survey period and source coverage."""
    source, metadata = entry["source"], entry["metadata"]
    product = entry["source_id"].removeprefix(f"{PACK_ID}_").split("_", 1)[0]
    if product not in PRODUCTS:
        return {}
    levels = (source.get("coverage_contract") or {}).get("geographic_levels") or source.get("geographic_levels") or []
    geography = {
        2: "Counties and county equivalents", "county": "Counties and county equivalents",
        3: "Census tracts", "tract": "Census tracts",
    }
    result = {"product": product, "geographies": [geography[level] for level in levels if level in geography]}
    years = metadata.get("available_years") or source.get("available_years")
    if not years:
        # A comma-delimited vintage explicitly lists editions in the frozen catalog.
        upstream = source.get("upstream_sources") or []
        vintage = str(upstream[0].get("vintage") or "") if upstream else ""
        if re.fullmatch(r"\d{4}(,\s*\d{4})*", vintage):
            years = [int(year) for year in vintage.split(",")]
    if product == "acs1":
        result["coverage_note"] = ACS_GAP
    if entry["source_id"] in SF2000 and "value" in entry["metrics"] and "population" not in entry["metrics"]:
        result["metric_aliases"] = {"population": "value"}
    if entry["source_id"].endswith("_summary") and product in {"acs1", "acs5"}:
        title = str(source.get("source_name") or "")
        if title:
            result["source_name"] = re.sub(r"\s+\d{4}[-\u2013\u2014]\d{4}$", "", title) + " (years vary by measure)"
        result["first_year_by_metric"] = {k: v["years"][0] for k, v in entry["metrics"].items()
                                          if isinstance(v, dict) and v.get("years") and not k.endswith("_moe")}
    if years:
        result["available_years"] = years
    fields = metadata.get("filterable_fields") or source.get("filterable_fields") or []
    if "geometry_source_year" in fields:
        result["boundary_edition_field"] = "geometry_source_year"
        result["boundary_basis"] = "source edition"
    if product in {"acs1", "acs5"}:
        result.update(period_years=1 if product == "acs1" else 5, year_meaning="Survey period end year")
        if entry["source_id"].endswith("_summary"):
            result["table_filter"] = "One table per row. Filter by the metric's table_id."
    return result


def metric_context(metric_id, record, entry, *, include_source=False):
    context = source_context(entry)
    if not context:
        return {}
    product = context["product"]
    name = str(record.get("name") or "")
    kind = "count" if product in {"decennial", "2000"} else "estimate"
    if "margin of error" in name.lower() or metric_id.endswith("_moe"):
        kind = "margin_of_error"
    result = {"measure_type": kind}
    if metric_id == "value" and context.get("metric_aliases"):
        result["query_aliases"] = ["population"]
    if kind == "margin_of_error" and product in {"acs1", "acs5"}:
        result["confidence_level"] = 0.90
    if record.get("description"):
        result["description"] = record["description"]
    years = context.get("available_years")
    bounds = record.get("years")
    if years and bounds:
        result["available_years"] = [year for year in years if int(bounds[0]) <= int(year) <= int(bounds[-1])]
    if include_source:
        source_years = context.pop("available_years", None)
        if source_years:
            result["source_available_years"] = source_years
        context.pop("first_year_by_metric", None)
        result.update(context)
    code = str(record.get("source_code") or "")
    if code and entry["source_id"].endswith("_summary") and re.fullmatch(r"B\d{5}_\d{3}[EM]", code):
        result["table_id"] = code.split("_", 1)[0]
    return result


def discovery_guide(index):
    sources = {entry["source_id"]: entry["metrics"] for entry in index}
    topics = []
    for name, (search, (suffix, metric), keywords) in TOPICS.items():
        source_id = f"{PACK_ID}_{suffix}"
        item = {"subject": name, "keywords": keywords, "search": search}
        if metric in sources.get(source_id, {}):
            item["recommended"] = {"source_id": source_id, "metric_id": metric}
        if any(metric in metrics for metrics in sources.values()):
            topics.append(item)
    return {
        "subjects": topics,
        "products": {key: value for key, value in PRODUCTS.items()
                     if any(source_id.startswith(f"{PACK_ID}_{key}_") for source_id in sources)},
        "geography_note": "Join observations on loc_id and geometry_source_year to use each row's boundary edition. Comparisons on a common boundary require separate harmonization.",
        "measurement_note": "ACS margins of error (MOE) are uncertainty measures at 90% confidence. Published numeric metrics exclude Census special codes retained in native fields. Dollar metrics use release-year dollars.",
    }


def _words(text):
    text = re.sub(r"\b(?:one|1)\s*-?\s*year\b", "acs1", text.lower())
    text = re.sub(r"\b(?:five|5)\s*-?\s*year\b", "acs5", text)
    text = re.sub(r"\b(?:counties|tracts|commuting|commutes)\b",
                  lambda match: {"counties": "county", "tracts": "tract"}.get(match[0], "commute"), text)
    text = re.sub(r"\bmargin(?:s)? of error\b", "moe", text)
    text = re.sub(r"\bbachelors\b", "bachelor", text)
    return " ".join(re.findall(r"[a-z0-9]+", text))


def search_rank(query, metric_id, record, entry):
    title = _words(f"{metric_id} {record.get('name') or ''}")
    body = _words(f"{title} {record.get('description') or ''} {record.get('source_code') or ''}")
    context = source_context(entry)
    source = entry["source"]
    source_title = str(source.get("source_name") or "").split(" | ", 1)[0]
    body += " " + _words(f"{source.get('source_name') or ''} {entry['source_id']}")
    kind = metric_context(metric_id, record, entry).get("measure_type")
    body += {"estimate": " estimate estimates", "count": " count counts", "margin_of_error": " moe"}.get(kind, "")
    if context.get("available_years"):
        body += " " + " ".join(map(str, context["available_years"]))
    if context.get("product") in {"acs1", "acs5"}:
        body += " acs"
    if metric_id == "population":
        body += " total population"
    terms = _words(query)
    terms = re.sub(r"\bamerican community survey\b", "acs", terms)
    terms = re.sub(r"\b(?:u s|united states|census bureau)\b", " ", terms)
    alias_hits_in_title = 0
    for alias, alternatives in ALIASES.items():
        if f" {alias} " in f" {terms} ":
            normal_alternatives = [_words(option) for option in alternatives]
            if not any(f" {option} " in f" {body} " for option in normal_alternatives):
                return None
            alias_hits_in_title += any(f" {option} " in f" {title} " for option in normal_alternatives)
            terms = re.sub(rf"\b{alias}\b", " ", terms)
    terms = set(terms.split()) - {"a", "by", "census", "for", "in", "of", "the", "us", "usa", "with"}
    if terms - set(body.split()) or not _words(query):
        return None
    if re.search(r"\b(?:19|20)\d{2}\b", query):
        metric_years = metric_context(metric_id, record, entry).get("available_years")
        if metric_years is not None and any(int(year) not in metric_years for year in terms if year.isdigit() and len(year) == 4):
            return None
    is_exact_id = query.strip().lower() in {metric_id.lower(), str(record.get("source_code") or "").lower()}
    if metric_id == "population" and terms == {"total", "population"}:
        is_exact_id = True
    return (not is_exact_id, kind == "margin_of_error" and "moe" not in terms,
            -(len(terms & set(title.split())) + alias_hits_in_title), len(title.split()), _words(source_title))
