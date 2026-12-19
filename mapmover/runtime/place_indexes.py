"""Read only the selected location partition and provider metadata for an index query."""

from datetime import date
from functools import lru_cache
import hashlib
import json
import math
import os
from pathlib import Path
import re
import unicodedata

import requests

from .index_catalog import active, OWNERS, ROOT, public_citation
from .provider_limits import ProviderBusy, ProviderGate
from .published_artifacts import read_artifact_bytes
from mapmover.paths import get_data_plane_mode

FX = "https://api.frankfurter.dev/v2/rates"
GATE = ProviderGate(1.0)


@lru_cache(maxsize=48)
def _object(root, owner, pin):
    if not re.fullmatch(r"[0-9a-f]{64}", pin):
        raise RuntimeError("Invalid index reference")
    path = f"{ROOT}/{owner}/objects/{pin}.json"
    raw = (Path(root) / path).read_bytes() if root else read_artifact_bytes(path)
    if hashlib.sha256(raw).hexdigest() != pin:
        raise RuntimeError("Index readback mismatch")
    return json.loads(raw)


def _key(text):
    folded = unicodedata.normalize("NFKD", text.casefold().replace(".", ""))
    return " ".join(
        re.findall(
            r"[^\W_]+|[$€£¥₹]",
            "".join(c for c in folded if not unicodedata.combining(c)),
        )
    )


def _code(source, label, allowed=None):
    if not isinstance(label, str) or not label.strip():
        raise ValueError("Choose a currency by name or three-letter code.")
    names = {}
    for row in source["names"]:
        for alias in (row["code"], row["name"], *row["aliases"].split("|")):
            if k := _key(alias):
                names.setdefault(k, set()).add(row["code"])
    text = re.sub(r"(?i)\s+per\s+U\.?S\.?\s+dollar\s*[-–—:]?\s*$", "", label.strip())
    codes = names.get(_key(text), set())
    if not codes and (pair := re.fullmatch(r"(.+?)\s*\(([^()]+)\)", text)):
        name, hint = pair.groups()
        codes = names.get(_key(name), set())
        if _key(hint) in names:
            codes = codes & names[_key(hint)]
        elif re.fullmatch(r"[A-Za-z]{3}", hint):
            codes = set()
    if allowed is not None:
        codes = codes.intersection(allowed)
    if len(codes) != 1:
        raise ValueError("Choose an unambiguous currency code valid for the request.")
    return next(iter(codes))


def _rate(day, base, quote):
    if base == quote:
        return 1
    with GATE.slot():
        with requests.get(
            FX,
            params=dict(date=day, base=base, quotes=quote, providers="ECB"),
            timeout=(3, 7),
            allow_redirects=False,
            stream=True,
        ) as response:
            if response.status_code == 429:
                GATE.cooldown(response.headers.get("Retry-After"))
                raise ProviderBusy(60)
            if response.status_code in (404, 422):
                return None
            response.raise_for_status()
            if response.status_code != 200:
                raise RuntimeError("Unexpected FX response")
            body = response.raw.read(16385, decode_content=True)
            if len(body) > 16384:
                raise RuntimeError("Oversize FX response")
            data = json.loads(body)
    if not isinstance(data, list) or len(data) > 1:
        raise RuntimeError("Unexpected FX rows")
    if not data or data[0].get("date") != day:
        return None
    row = data[0]
    rate = row.get("rate")
    if (
        row.get("base") != base
        or row.get("quote") != quote
        or type(rate) not in (float, int)
        or not math.isfinite(rate)
        or rate <= 0
    ):
        raise RuntimeError("Invalid FX pair")
    return rate


def query(payload):
    pack = payload["pack_id"]
    selector = active(pack)
    if not selector:
        raise RuntimeError("Index unavailable")
    filters = payload.get("filters")
    if (
        not isinstance(filters, dict)
        or set(filters) - {"region_ids", "equals", "time"}
        or payload.get("sort")
    ):
        raise ValueError(
            "Use one region_ids entry and the filters listed by get_pack. Omit sort."
        )
    ids, eq, period = (
        filters.get("region_ids"),
        filters.get("equals", {}),
        filters.get("time", {}),
    )
    if not isinstance(ids, list) or len(ids) != 1 or not isinstance(ids[0], str):
        raise ValueError(
            "Select exactly one Global Admin 0–2 loc_id or verified alias."
        )
    if (
        not isinstance(eq, dict)
        or not isinstance(period, dict)
        or set(period) - {"value", "granularity"}
    ):
        raise ValueError("Use one time.value and an equals object.")
    if payload.get("source_id") not in (None, pack):
        raise ValueError("Use the source ID shown by get_pack.")
    metrics = payload.get("metrics")
    if (
        not isinstance(metrics, list)
        or len(metrics) != 1
        or not isinstance(metrics[0], str)
    ):
        raise ValueError("Select one metric listed by get_pack.")
    metric = metrics[0]
    limit, offset = payload.get("limit", 50), payload.get("offset", 0)
    if type(limit) != int or not 1 <= limit <= 100 or type(offset) != int or offset < 0:
        raise ValueError("Use limit 1–100 and a nonnegative offset.")
    loc = ids[0].strip().upper()
    root = (
        os.environ.get("DAEDALMAP_INDEX_ROOT")
        if get_data_plane_mode() != "cloud"
        else None
    )

    def load(key):
        return _object(root, OWNERS[pack], selector["objects"][key])

    match = load(hashlib.sha256(loc.encode()).hexdigest()[0]).get(loc)
    if not match:
        raise ValueError(
            "No Global polygon for this ID. Select a Global Admin 0–2 ID or verified alias."
        )
    key, indices = match
    src = load("source")
    country = key.split("-")[0]
    geo = dict(
        loc_id=loc,
        global_id=key,
        admin0=country,
        version=selector["geometry_version"],
        relationship="direct" if loc == key else "verified_alias",
    )
    result = dict(
        pack_id=pack,
        source_id=pack,
        request_id=payload.get("request_id"),
        access_mode="remote",
        delivery="remote",
        bridge_type="remote_data",
        geometry=geo,
        metrics=metrics,
        provenance=dict(
            build_id=selector["build_id"],
            source_release=selector["revision"],
            citation=public_citation(pack, selector),
            global_manifest=selector["global_manifest"],
        ),
    )
    stamp = period.get("value")
    plan = {}
    if pack == "currency_fx":
        if metric not in ("currency_code", "exchange_rate") or set(eq) - {
            "base",
            "currency",
        }:
            raise ValueError(
                "Select currency_code or exchange_rate. Use equals.base and equals.currency for rates."
            )
        if (
            not isinstance(stamp, str)
            or not re.fullmatch(r"\d{4}-\d\d-\d\d", stamp)
            or period.get("granularity", "daily") != "daily"
        ):
            raise ValueError("Use one date in YYYY-MM-DD format.")
        if date.fromisoformat(stamp) > date.today():
            raise ValueError("Use a date through today.")
        codes = sorted(
            {
                r["code"]
                for r in src["periods"].get(country, [])
                if (not r["start"] or r["start"] <= stamp)
                and (not r["end"] or r["end"] >= stamp)
            }
        )
        geo["currency_scope"] = "admin0" if key == country else "inherited_from_admin0"
        result.update(query_mode="remote_fetch", currencies=codes)
        if metric == "currency_code":
            if eq:
                raise ValueError("Omit equals for a complete tender list.")
            rows = [dict(loc_id=loc, time=stamp, currency_code=c) for c in codes]
        elif not codes:
            rows = []
        else:
            if len(codes) > 1 and "currency" not in eq:
                raise ValueError(
                    "Choose filters.equals.currency from " + ", ".join(codes)
                )
            base = _code(src, eq.get("base", "USD"))
            quote = _code(src, eq.get("currency", codes[0]), codes)
            result.update(
                base=base,
                quote=quote,
                units=f"{quote} per {base}",
                method="identity"
                if base == quote
                else "ECB via Frankfurter, exact date only",
            )
            rate = _rate(stamp, base, quote) if not offset else None
            if offset:
                raise ValueError("A rate returns at most one row. Use offset 0.")
            rows = (
                []
                if rate is None
                else [
                    dict(
                        loc_id=loc,
                        time=stamp,
                        base=base,
                        currency=quote,
                        exchange_rate=rate,
                    )
                ]
            )
        if not rows:
            result["availability_status"] = (
                "no_exact_date" if codes else "no_currency_coverage"
            )
    elif pack == "global_building_atlas":
        if metric != "building_files" or eq or period:
            raise ValueError("Select building_files and one region only.")
        rows = [
            dict(
                src["tiles"][i],
                url=f"{src['source']}/resolve/{src['revision']}/{src['tiles'][i]['path']}",
            )
            for i in indices
        ]
        plan = dict(
            component=src["component"],
            terms=src["terms"],
            transfer_bytes=sum(r["bytes"] for r in rows),
            instructions="Download candidate ODbL files from the provider. Verify CRS (coordinates can be EPSG:3857 despite EPSG:4326 labels), transform the Global boundary, intersect and deduplicate at tile edges. No listed file does not mean zero buildings.",
        )
    else:
        scenario = eq.get("scenario")
        if (
            metric != "tas"
            or set(eq) != {"scenario"}
            or scenario not in ("ssp245", "ssp585")
        ):
            raise ValueError(
                "Select tas with filters.equals.scenario ssp245 or ssp585."
            )
        if (
            not isinstance(stamp, str)
            or not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", stamp)
            or not "2015-01" <= stamp <= "2100-12"
            or period.get("granularity", "monthly") != "monthly"
        ):
            raise ValueError("Use one month from 2015-01 through 2100-12.")
        run = src["runs"][scenario]
        t = (int(stamp[:4]) - 2015) * 12 + int(stamp[5:]) - 1
        ct, cy, cx = run["chunks"]
        rows = [dict(y=y, x=x) for y, x in indices]
        plan = dict(
            url=run["url"],
            model=src["model"],
            member=src["member"],
            calendar=src["calendar"],
            scenario=scenario,
            variable="tas",
            units="K",
            month=stamp,
            time_index=t,
            grid="gn",
            table="Amon",
            decoded_chunk_bytes=len({(t // ct, y // cy, x // cx) for y, x in indices})
            * math.prod(run["chunks"])
            * run["itemsize"],
            license=run["license"],
            instructions="Open the consolidated Zarr store. Select tas at time_index and paired lat[y], lon[x] indices across all pages. Cells intersect the boundary. Values are modeled, with no regional weighting applied.",
        )
    selected = rows[offset : offset + limit]
    end = offset + len(selected)
    more = end < len(rows)
    result.update(
        limit=limit, offset=offset, truncated=more, next_offset=end if more else None
    )
    if plan:
        plan.update(
            action="remote_handoff",
            items=selected,
            total_items=len(rows),
            item_count=len(selected),
        )
        result.update(
            query_mode="remote_handoff",
            rows=[],
            row_count=0,
            total_rows=0,
            next_step=plan,
        )
    else:
        result.update(rows=selected, row_count=len(selected), total_rows=len(rows))
    return result
