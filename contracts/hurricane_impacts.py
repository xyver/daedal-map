"""Public row identity and scope codes for NHC hurricane impact observations."""

STORM_LABEL_COLUMNS = {"name": "storm_name", "parent_event_id": "ibtracs_event_id"}

IMPACT_SCOPE_CODEBOOKS = {
    "nhc_season_pdf_impacts": {
        "measure_scope": {
            "US": "United States",
            "storm_as_summarized_by_nhc": "Whole storm as summarized by NHC",
        },
    },
    "nhc_tcr_reported_impacts": {
        "reported_scope": {
            "CA": "Canada",
            "CU": "Cuba",
            "CV": "Cabo Verde",
            "DO": "Dominican Republic",
            "GD": "Grenada",
            "GP": "Guadeloupe",
            "HT": "Haiti",
            "JM": "Jamaica",
            "KY": "Cayman Islands",
            "MX": "Mexico",
            "MX-GRO": "Guerrero, Mexico",
            "PR": "Puerto Rico",
            "US": "United States",
            "US-FL": "Florida, United States",
            "US-GA": "Georgia, United States",
            "US-IN": "Indiana, United States",
            "US-LA": "Louisiana, United States",
            "US-NC": "North Carolina, United States",
            "US-NH": "New Hampshire, United States",
            "US-NY": "New York, United States",
            "US-SC": "South Carolina, United States",
            "US-TN": "Tennessee, United States",
            "US-TX": "Texas, United States",
            "US-VA": "Virginia, United States",
            "US-VT": "Vermont, United States",
            "US_as_reported": "United States reporting footprint specified in the NHC storm report",
            "VC": "Saint Vincent and the Grenadines",
            "VE": "Venezuela",
            "VE-R": "Sucre, Venezuela",
            "storm_as_reported": "Whole storm as reported by NHC",
        },
    },
}
