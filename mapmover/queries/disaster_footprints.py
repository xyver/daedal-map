"""Opt-in local map layers from the selected event release."""
from pathlib import Path
import re

from mapmover.queries.disaster_paths import release_data


def map_directory(path: Path, pack: str):
    base = release_data(path, pack)
    return base / "map_inputs" if base else None


def footprint(folder, event_id, limit, *, summary=False, basis=None):
    import pyarrow.parquet as pq
    import shapely

    empty = {"kind": "none", "geometry": None}
    if not event_id or folder is None or not (folder / "event_lookup.parquet").is_file():
        return empty
    hits = pq.read_table(folder / "event_lookup.parquet", filters=[("event_id", "=", event_id)],
                         use_threads=False).to_pylist()
    if basis is not None:
        hits = [hit for hit in hits if hit["basis"] == basis]
    if not hits:
        return empty
    if summary:
        layers = []
        for hit in hits:
            layer = {"basis": hit["basis"]}
            if hit.get("mmi_floor") is not None:
                layer.update(mmi_floor=hit["mmi_floor"], mmi_upper_exclusive=hit["mmi_floor"] + 1,
                             area_km2=hit["area_km2"])
            layers.append(layer)
        layers.sort(key=lambda layer: layer.get("mmi_floor", 0))
        return {"kind": "footprint_summary", "geometry": None, "layers": layers[:limit],
                "count": min(limit, len(layers)), "truncated": len(layers) > limit,
                "measurement_note": ("Modeled shaking bands describe exposure, not observed damage."
                                     if "mmi_floor" in layers[0] else
                                     "Different footprint methods may overlap. Check each layer?s basis before combining areas.")}
    features = []
    for hit in hits[:limit]:
        part = hit["part"]
        group, offset = hit["row_group"], hit["row_offset"]
        if not re.fullmatch(r"[A-Za-z0-9_]+", part) or min(group, offset) < 0:
            raise ValueError("Invalid map locator")
        with pq.ParquetFile(folder / (part + ".parquet")) as table:
            row = table.read_row_group(group, use_threads=False).slice(offset, 1).to_pylist()
        if not row or row[0]["event_id"] != event_id or row[0]["basis"] != hit["basis"]:
            raise ValueError("Map index and footprint disagree")
        record = row[0]
        geom = shapely.from_wkb(record["geometry"])
        if geom.is_empty or geom.geom_type not in ("Polygon", "MultiPolygon"):
            raise ValueError("Expected a polygon footprint")
        props = {"event_id": event_id, "basis": record["basis"]}
        if record["mmi_floor"] is not None:
            props["mmi_floor"] = record["mmi_floor"]
            props["mmi_upper_exclusive"] = record["mmi_floor"] + 1
        features.append({"type": "Feature", "properties": props, "geometry": geom.__geo_interface__})
    return {"kind": "footprint", "geometry": {"type": "FeatureCollection", "features": features},
            "truncated": len(hits) > limit, "count": len(features),
            "measurement_note": "Each feature has its own evidence basis. Modeled exposure does not establish observed damage."}


def runup_points(observations):
    features = []
    for row in observations.get("rows", []):
        lon, lat = row.get("longitude"), row.get("latitude")
        if lon is None or lat is None or not (-180 <= lon <= 180 and -90 <= lat <= 90):
            continue
        props = {k: row[k] for k in ("runup_id", "measurement_type_id", "water_height_m") if k in row}
        features.append({"type": "Feature", "properties": props,
                         "geometry": {"type": "Point", "coordinates": [lon, lat]}})
    return {"kind": "runup_points" if features else "none",
            "geometry": {"type": "FeatureCollection", "features": features} if features else None,
            "count": len(features), "truncated": observations.get("truncated", False),
            "measurement_note": "Observation points do not establish inundation extent.",
            **({"error": observations["error"]} if "error" in observations else {})}
