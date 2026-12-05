"""Import kit schema module.

The schema module is the one column list, so these lock that shared columns
have one type everywhere, that a file's schema is compared exactly, and that
required and enumerated values are checked.
"""

from __future__ import annotations

import pyarrow as pa

from import_kit import schema


def test_every_table_column_is_declared_once():
    for spec in schema.TABLES.values():
        assert len(set(spec.columns)) == len(spec.columns), spec.name
        for name in spec.columns:
            assert name in schema.COLUMNS, (spec.name, name)
        for name in spec.sort:
            assert name in spec.columns, (spec.name, name)


def test_time_columns_are_utc_microseconds():
    for name in ("timestamp", "reference_date", "valid_from", "end_timestamp", "retrieved_at"):
        column = schema.COLUMNS[name]
        assert column.type == pa.timestamp("us", tz="UTC"), name


def test_only_shape_banks_and_admin_serving_rows_carry_geometry():
    assert schema.GEOMETRY_TABLES == {"shapes", "admin_spine"}
    assert "geometry" not in schema.TABLES["places"].columns


def test_matching_schema_has_no_issues():
    spec = schema.TABLES["places"]
    assert schema.check_schema("places", spec.arrow_schema()) == []


def test_schema_differences_are_reported():
    good = schema.TABLES["relationships"].arrow_schema()
    fields = [good.field(name) for name in good.names if name != "source_id"]
    fields[3] = pa.field("weight", pa.float32(), nullable=True)
    fields.append(pa.field("note", pa.string()))
    problems = {(issue.column, issue.problem) for issue in
                schema.check_schema("relationships", pa.schema(fields))}
    assert ("source_id", "missing column") in problems
    assert ("note", "undeclared column") in problems
    assert ("weight", "type float, declared double") in problems


def test_observation_metrics_are_declared_per_source():
    metric = pa.field("population", pa.int64())
    built = schema.TABLES["observations"].arrow_schema([metric])
    assert built.names == ["loc_id", "timestamp", "year", "source_id", "population"]
    assert schema.check_schema("observations", built, [metric]) == []


def test_required_and_enumerated_values():
    table = pa.table({
        "series_id": ["s1", "s2"],
        "family": ["administrative", None],
        "system": [None, "ZCTA"],
        "publisher": ["Census", "Census"],
        "product": ["TIGER", "TIGER"],
        "representation": ["full", "full"],
        "geometry_type": ["polygon", "surface"],
        "topology": ["coverage", None],
    })
    problems = {(issue.column, issue.problem.split(" [")[0]) for issue in
                schema.check_values("series", table)}
    assert ("family", "1 null values in a required column") in problems
    assert ("geometry_type", "undeclared values") in problems


def test_blank_names_are_reported():
    table = pa.table({"loc_id": ["USA"], "name": ["  "]})
    problems = [issue.problem for issue in schema.check_values("places", table)]
    assert "1 blank names" in problems
