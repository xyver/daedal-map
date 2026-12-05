"""Every table's columns, Arrow types, nullability, and sort order.

This is the one column list. Converters, validators, the writer, the site, and
the docs read it; no other copy exists. The tables and their meaning are
specified in the data redo design (Tables, Time, Storage). A column shared by
several tables is declared once in ``COLUMNS`` and has the same type wherever
it appears.

Nullable means the value may be unknown. Evidence columns are never filled
with a default to look complete; null is the honest value.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Iterable, Mapping

import pyarrow as pa


TIMESTAMP = pa.timestamp("us", tz="UTC")
BBOX = pa.struct([
    ("xmin", pa.float64()), ("ymin", pa.float64()),
    ("xmax", pa.float64()), ("ymax", pa.float64()),
])

GEOMETRY_TYPES = ("polygon", "line", "point", "none")
TOPOLOGIES = ("coverage", "independent")
SHAPE_FORMS = ("exact", "display")
EDITION_OUTCOMES = ("created", "ended", "unchanged", "renamed", "redrawn", "datum_shift", "reused", "recoded",
                    "split", "merged", "redesigned", "dissolved")
WEIGHT_BASES = ("area", "length", "count", "population", "official")
TIME_PRECISIONS = ("year", "month", "week", "day", "instant")
GEOPARQUET_GEOMETRY_TYPES = {
    "polygon": "MultiPolygon",
    "line": "MultiLineString",
    "point": "MultiPoint",
}


@dataclass(frozen=True)
class Column:
    name: str
    type: pa.DataType
    nullable: bool
    meaning: str
    values: tuple[str, ...] = ()


def _c(name, type_, nullable, meaning, values=()):
    return Column(name, type_, nullable, meaning, tuple(values))


_COLUMN_LIST = [
    # Identity and keys
    _c("loc_id", pa.string(), False, "Canonical place ID, composed from parent_loc_id, system, and code."),
    _c("parent_loc_id", pa.string(), True, "Spine place whose authority issues the code; null only for a unit's top place."),
    _c("family", pa.string(), False, "Canonical geometry family from the vocabulary file."),
    _c("system", pa.string(), True, "Registered system token of the code scheme; null for spine places."),
    _c("code", pa.string(), False, "The place's own code without its parent's digits, plus any reuse ordinal."),
    _c("level", pa.int8(), True, "Admin level of a spine place; null for non-spine places."),
    _c("admin_1_loc_id", pa.string(), True, "Admin 1 owner used to route deep admin-spine rows."),
    _c("name", pa.string(), False, "Display name; nonblank."),
    _c("native_code", pa.string(), True, "The publisher's code exactly as published."),
    _c("classification", pa.string(), True, "Class code from an established classification in the vocabulary file."),
    _c("series_id", pa.string(), False, "One product in one representation from one publisher."),
    _c("source_id", pa.string(), False, "Key into the package's sources table."),
    _c("edition_id", pa.string(), False, "One published edition of a series."),
    _c("shape_hash", pa.string(), False, "SHA-256 of the normalized shape WKB."),
    _c("form", pa.string(), False, "exact or display.", SHAPE_FORMS),
    # series
    _c("publisher", pa.string(), False, "Publishing authority."),
    _c("product", pa.string(), False, "Publisher's product name."),
    _c("representation", pa.string(), False, "Publisher's representation of the product, such as generalized or full resolution."),
    _c("geometry_type", pa.string(), False, "Declared geometry type of every shape in the series.", GEOMETRY_TYPES),
    _c("topology", pa.string(), True, "coverage or independent; declared for polygon series.", TOPOLOGIES),
    # sources
    _c("reference_date", TIMESTAMP, True, "Date the edition describes, at reference_precision."),
    _c("reference_precision", pa.string(), True, "Precision of reference_date.", TIME_PRECISIONS),
    _c("dataset_url", pa.string(), False, "URL that leads to the dataset itself, never a licence page."),
    _c("edition_evidence_url", pa.string(), True, "URL that evidences the edition and its date."),
    _c("licence_id", pa.string(), True, "Factual licence label, resolved by the licence chain."),
    _c("licence_url", pa.string(), True, "Licence terms URL."),
    _c("attribution_text", pa.string(), True, "Exact attribution text where the publisher requires it."),
    _c("raw_sha256", pa.string(), True, "SHA-256 of the downloaded raw archive."),
    _c("retrieved_at", TIMESTAMP, True, "When the raw archive was downloaded."),
    _c("edition_retained", pa.bool_(), True, "Whether the publisher keeps this edition downloadable."),
    _c("source_crs", pa.string(), True, "The publisher's declared CRS."),
    _c("transform_id", pa.string(), True, "Transformation to CRS84, tolerance, and code versions."),
    # places validity
    _c("valid_from", TIMESTAMP, True, "Legal start, filled only with evidence."),
    _c("valid_to", TIMESTAMP, True, "Legal end, filled only with evidence."),
    _c("valid_precision", pa.string(), True, "Precision of valid_from and valid_to.", TIME_PRECISIONS),
    # shape_history
    _c("first_edition", pa.string(), False, "First edition of the run."),
    _c("last_edition", pa.string(), False, "Last edition of the run."),
    _c("outcome", pa.string(), False, "Reviewed result for one code in one source edition.", EDITION_OUTCOMES),
    _c("previous_shape_hash", pa.string(), True, "Exact shape hash in the preceding series edition."),
    _c("current_shape_hash", pa.string(), True, "Exact shape hash in this source edition."),
    _c("evidence_url", pa.string(), True, "Evidence for a reviewed edition transition."),
    _c("anchor_loc_id", pa.string(), True, "Spine place the shape is anchored at for this run."),
    _c("size_level", pa.int8(), True, "Spine depth matching the shape's size or containment."),
    # shapes
    _c("geometry", pa.binary(), False, "WKB in OGC:CRS84, of the series' geometry type."),
    _c("bbox", BBOX, False, "GeoParquet 1.1 covering of geometry."),
    _c("centroid_lon", pa.float64(), True, "Detail-derived CRS84 centroid longitude; null on standalone Display shape rows."),
    _c("centroid_lat", pa.float64(), True, "Detail-derived CRS84 centroid latitude; null on standalone Display shape rows."),
    # relationships
    _c("from_loc_id", pa.string(), False, "Relationship start; may be in another unit."),
    _c("to_loc_id", pa.string(), False, "Relationship end; may be in another unit."),
    _c("kind", pa.string(), False, "Relationship kind, such as superseded_by, part_of, or crosswalk."),
    _c("weight", pa.float64(), True, "Share carried by the relationship."),
    _c("weight_basis", pa.string(), True, "What weight measures.", WEIGHT_BASES),
    # aliases and level names
    _c("alias_system", pa.string(), False, "Registered alias system of the value."),
    _c("value", pa.string(), False, "Raw alias or level word, never pre-normalized."),
    _c("lang", pa.string(), True, "Language tag of the value."),
    _c("is_preferred", pa.bool_(), False, "Preferred word for the level in this language."),
    # data and events
    _c("timestamp", TIMESTAMP, False, "Start of the row's period, UTC."),
    _c("year", pa.int32(), False, "period_year(timestamp, precision); historical numbering, no year 0."),
    _c("event_id", pa.string(), False, "DaedalMap event ID."),
    _c("source_event_id", pa.string(), True, "The publisher's event ID."),
    _c("end_timestamp", TIMESTAMP, True, "End of the event, UTC."),
    _c("latitude", pa.float64(), True, "WGS84 latitude."),
    _c("longitude", pa.float64(), True, "WGS84 longitude in -180 to 180."),
]

COLUMNS: dict[str, Column] = {column.name: column for column in _COLUMN_LIST}
if len(COLUMNS) != len(_COLUMN_LIST):
    raise RuntimeError("schema: a column is declared twice")


@dataclass(frozen=True)
class TableSpec:
    """One table: its declared columns in order and its sort order.

    ``overrides`` changes nullability for a shared column in this table only
    (``relationships.edition_id`` may be null; ``sources.series_id`` is null
    for data sources). ``sort`` names the declared sort columns; an empty sort
    means the writer receives the order from the caller (``shapes`` sorts by
    the holder ``loc_id``, which is not one of its columns). ``extra_columns``
    marks tables whose named metric columns are declared per source.
    """

    name: str
    columns: tuple[str, ...]
    sort: tuple[str, ...]
    overrides: Mapping[str, bool] = field(default_factory=dict)
    geometry_column: str | None = None
    extra_columns: bool = False
    note: str = ""

    def column(self, name: str) -> Column:
        base = COLUMNS[name]
        if name in self.overrides:
            return Column(base.name, base.type, self.overrides[name], base.meaning, base.values)
        return base

    def arrow_schema(self, extra: Iterable[pa.Field] = ()) -> pa.Schema:
        extra = list(extra)
        if extra and not self.extra_columns:
            raise ValueError(f"{self.name} declares no extra columns")
        fields = [pa.field(c.name, c.type, nullable=c.nullable)
                  for c in (self.column(name) for name in self.columns)]
        clashes = {f.name for f in extra} & set(self.columns)
        if clashes:
            raise ValueError(f"{self.name}: extra columns reuse declared names {sorted(clashes)}")
        return pa.schema(fields + extra)


TABLES: dict[str, TableSpec] = {spec.name: spec for spec in (
    TableSpec("series", ("series_id", "family", "system", "publisher", "product",
                         "representation", "geometry_type", "topology"),
              sort=("series_id",)),
    TableSpec("sources", ("source_id", "series_id", "edition_id", "reference_date",
                          "reference_precision", "dataset_url", "edition_evidence_url",
                          "licence_id", "licence_url", "attribution_text", "raw_sha256",
                          "retrieved_at", "edition_retained", "source_crs", "transform_id"),
              sort=("source_id",), overrides={"series_id": True},
              note="One row per published edition; data sources have no series_id."),
    TableSpec("places", ("loc_id", "parent_loc_id", "family", "system", "code", "level",
                         "name", "native_code", "classification", "valid_from", "valid_to",
                         "valid_precision"),
              sort=("loc_id",)),
    TableSpec("identity_presence", ("source_id", "series_id", "edition_id", "loc_id"),
              sort=("series_id", "edition_id", "loc_id"),
              note="A place observed without a shape in this source edition, after native components are grouped."),
    TableSpec("shape_history", ("series_id", "loc_id", "form", "shape_hash", "first_edition",
                                "last_edition", "anchor_loc_id", "size_level", "valid_from",
                                "valid_to"),
              sort=("loc_id", "first_edition")),
    TableSpec("edition_decisions", ("source_id", "series_id", "edition_id", "loc_id",
                                    "outcome", "previous_shape_hash", "current_shape_hash",
                                    "evidence_url"),
              sort=("series_id", "edition_id", "loc_id")),
    TableSpec("shapes", ("shape_hash", "form", "geometry", "bbox",
                         "centroid_lon", "centroid_lat"),
              sort=(), geometry_column="geometry",
              note="Sorted by the loc_id of the first history row that uses each shape."),
    TableSpec("admin_spine", ("loc_id", "parent_loc_id", "level", "admin_1_loc_id",
                               "name", "series_id", "edition_id", "shape_hash",
                               "geometry", "bbox", "centroid_lon", "centroid_lat"),
              sort=("loc_id",), geometry_column="geometry",
              overrides={"parent_loc_id": True, "admin_1_loc_id": True, "level": False},
              note="Current-edition serving geometry, partitioned nationally at Admin 0-3 and by Admin 1 owner below."),
    TableSpec("admin_spine_routes", ("loc_id", "level", "admin_1_loc_id"),
              sort=("loc_id",), overrides={"level": False, "admin_1_loc_id": True},
              note="Current spatial admin ID to national or Admin 1-owned serving file."),
    TableSpec("relationships", ("from_loc_id", "to_loc_id", "kind", "weight", "weight_basis",
                                "edition_id", "source_id"),
              sort=("from_loc_id",), overrides={"edition_id": True},
              note="A second file sorted by to_loc_id only where measured as latency-critical."),
    TableSpec("aliases", ("loc_id", "alias_system", "value", "lang", "source_id",
                          "valid_from", "valid_to"),
              sort=("loc_id", "valid_from"),
              note="valid_from stands in for first_edition, which aliases do not carry."),
    TableSpec("level_names", ("level", "value", "lang", "is_preferred"),
              sort=("level",), overrides={"level": False}),
    TableSpec("observations", ("loc_id", "timestamp", "year", "source_id"),
              sort=(), extra_columns=True,
              note="One table per data source; sort declared per pack: (loc_id, timestamp) or (year, loc_id)."),
    TableSpec("events", ("event_id", "source_event_id", "timestamp", "end_timestamp",
                         "latitude", "longitude", "anchor_loc_id", "source_id"),
              sort=(), extra_columns=True,
              note="Source event fields are per-source columns; sort declared per pack."),
)}

GEOMETRY_TABLES = frozenset(name for name, spec in TABLES.items() if spec.geometry_column)


@dataclass(frozen=True)
class SchemaIssue:
    table: str
    column: str | None
    problem: str


def check_schema(table_name: str, schema: pa.Schema,
                 extra: Iterable[pa.Field] = ()) -> list[SchemaIssue]:
    """Compare a written file's schema with the declared one.

    Field order, names, types, and nullability must match exactly; for tables
    with per-source columns, ``extra`` declares them.
    """
    spec = TABLES[table_name]
    expected = spec.arrow_schema(extra)
    issues: list[SchemaIssue] = []
    expected_names = expected.names
    actual_names = schema.names
    for name in expected_names:
        if name not in actual_names:
            issues.append(SchemaIssue(table_name, name, "missing column"))
    for name in actual_names:
        if name not in expected_names:
            issues.append(SchemaIssue(table_name, name, "undeclared column"))
    if not issues and actual_names != expected_names:
        issues.append(SchemaIssue(table_name, None, "columns out of declared order"))
    for name in expected_names:
        if name not in actual_names:
            continue
        want, have = expected.field(name), schema.field(name)
        if not have.type.equals(want.type):
            issues.append(SchemaIssue(table_name, name, f"type {have.type}, declared {want.type}"))
        if have.nullable and not want.nullable:
            issues.append(SchemaIssue(table_name, name, "nullable, declared required"))
    return issues


def check_values(table_name: str, table: pa.Table) -> list[SchemaIssue]:
    """Required columns hold no nulls and enumerated columns hold declared values."""
    import pyarrow.compute as pc

    spec = TABLES[table_name]
    issues: list[SchemaIssue] = []
    for name in spec.columns:
        if name not in table.column_names:
            continue
        column = spec.column(name)
        data = table.column(name)
        if not column.nullable and data.null_count:
            issues.append(SchemaIssue(table_name, name, f"{data.null_count} null values in a required column"))
        if column.values:
            present = pc.unique(pc.drop_null(data)).to_pylist()
            unknown = sorted(set(present) - set(column.values))
            if unknown:
                issues.append(SchemaIssue(table_name, name, f"undeclared values {unknown[:10]}"))
    if "name" in spec.columns and "name" in table.column_names:
        blank = pc.sum(pc.equal(pc.utf8_trim_whitespace(table.column("name")), "")).as_py() or 0
        if blank:
            issues.append(SchemaIssue(table_name, "name", f"{blank} blank names"))
    return issues
