"""Edition-aware named-water contacts. These are neither aliases nor weights."""
from functools import lru_cache
import hashlib
import re
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from mapmover.runtime.published_artifacts import read_artifact_bytes, read_artifact_json

FAMILY = "marine_country"
ROOT = "geometry/marine/crosswalks/country_intersections"
PAGE = 50


@lru_cache(maxsize=2)
def _selector(minute):
    index = read_artifact_json(ROOT+"/index.json")
    if (index.get("schema_version") != 1 or index.get("relationship_type") != "intersects"
            or not index.get("countries") or not index.get("marine_geometry_release")):
        raise ValueError("Invalid water relationship index")
    return index


@lru_cache(maxsize=4)
def _partition(country, sha, snapshot):
    if not re.fullmatch("[A-Z]{3}",country) or not re.fullmatch("[0-9a-f]{64}",sha):
        raise ValueError("Invalid partition")
    data = read_artifact_bytes(f"{ROOT}/objects/{sha}/{country}.parquet")
    if hashlib.sha256(data).hexdigest() != sha:
        raise ValueError("Water partition changed")
    table = pq.read_table(pa.BufferReader(data))
    meta = table.schema.metadata or {}
    if (meta.get(b"contract") != b"marine_country_intersections_v1"
            or meta.get(b"snapshot") != snapshot.encode()):
        raise ValueError("Incorrect water snapshot")
    return table


def _error(loc_id, code, message):
    return dict(loc_id=loc_id,error=dict(code=code,message=message))


def lookup(loc_ids, payload):
    if payload.get("connection_group","all") not in ("all","overlaps") or payload.get("min_overlap_share",0):
        return [_error(i,"invalid_crosswalk_filter","Use overlaps without a minimum share. Water contacts have no area weights.") for i in loc_ids]
    when = payload.get("as_of")
    offset = payload.get("connection_offset",0)
    matches = {i:[] for i in loc_ids}
    scopes = {i:[] for i in loc_ids}
    failed = set()
    unsupported = set()
    try:
        index = _selector(int(time.monotonic()//60))
        for country, record in index["countries"].items():
            ids = [i for i in matches if i.startswith("MARINE-") or i.split("-",1)[0] in record["prefixes"]]
            if not ids:
                continue
            year = when.year if when else max(record["years"])
            if year not in record["years"]:
                unsupported.update(ids)
                continue
            try:
                table = _partition(country,record["sha256"],record["snapshot_sha256"])
                if len(table)!=record["rows"]:
                    raise ValueError("Truncated partition")
                keys = pa.array(ids)
                mask = pc.or_(pc.is_in(table["country_id"],value_set=keys),pc.is_in(table["marine_id"],value_set=keys))
                active = pc.or_kleene(pc.is_null(table["year"]),pc.equal(table["year"],year))
                rows = table.filter(pc.and_(mask,active)).to_pylist()
            except Exception:
                failed.update(ids)
                continue
            for i in ids:
                scopes[i].append(dict(country=country,edition_year=year,release=record["country_geometry_release"]))
            for r in rows:
                for src,dst,name in (("country_id","marine_id","water_name"),("marine_id","country_id","country_name")):
                    if r[src] not in matches:
                        continue
                    matches[r[src]].append(dict(loc_id=r[dst],name=r[name],country=country,
                        relationship_type="intersects",country_layer=r["layer"],
                        country_name=r["country_name"],water_name=r["water_name"],
                        country_edition_year=r["country_edition_year"],country_source=r["country_source"],
                        country_first_year=r["first_y"],country_last_year=r["last_y"],
                        marine_source=r["marine_source"],marine_publication_year=r["marine_publication_year"]))
    except Exception:
        failed.update(loc_ids)
    output = []
    for i in loc_ids:
        if i in failed:
            output.append(_error(i,"crosswalk_unavailable","The selected water index could not be verified."))
        elif i in unsupported:
            output.append(_error(i,"unsupported_edition","The requested year is outside the indexed country editions."))
        elif not scopes[i]:
            output.append(_error(i,"crosswalk_scope_unavailable","No water index is selected for this scope."))
        else:
            links = sorted(matches[i],key=lambda r:(r["country"],r["country_layer"],r["loc_id"]))
            more = offset+PAGE<len(links)
            output.append(dict(loc_id=i,connection_family=FAMILY,connection_group="overlaps",
                connections=links[offset:offset+PAGE],connection_count=len(links),connection_offset=offset,
                connection_limit=PAGE,has_more=more,next_connection_offset=offset+PAGE if more else None,
                country_editions=scopes[i],marine_geometry_release=index["marine_geometry_release"],
                time_basis="static_water_snapshot",weight_basis=None,exact_id_alias=None,
                attribution=index.get("attribution",[])+[credit for scope in scopes[i]
                    for credit in index["countries"][scope["country"]].get("attribution",[])],
                guidance="Includes boundary contacts and nested waters. Do not sum or allocate. "
                         "Historical admin editions use a fixed water snapshot. Check source editions. "
                         "No recorded contact does not prove dry land. Check points separately. "
                         "These links do not determine jurisdiction."))
    return output
