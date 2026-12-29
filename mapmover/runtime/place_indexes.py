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

from contracts.observation_semantics import previous_observation
from .index_catalog import active, OWNERS, ROOT, EXECUTION, public_citation, BUILDING_PAGE_SIZE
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


class IndexQueryError(ValueError):
    def __init__(self, code, message, **details):
        super().__init__(message)
        self.code = code
        self.details = details


# https://api.frankfurter.dev/v2/currencies?providers=ECB, reviewed 2026-12-18.
# Open periods have no known end. Refresh at provider review, never per query.
_ECB_PERIODS = {
    code: (start, end)
    for start, end, codes in (
        ("2000-01-13", "2020-10-30", "ARS DZD MAD TWD"),
        (
            "1999-01-04",
            None,
            "AUD CAD CHF CZK DKK EUR GBP HKD HUF IDR ISK JPY KRW MXN MYR NOK NZD PHP PLN RON SEK SGD THB TRY USD ZAR",
        ),
        ("2000-07-19", "2025-12-31", "BGN"),
        ("2000-01-13", None, "BRL CNY ILS INR"),
        ("1999-01-04", "2007-12-31", "CYP MTL"),
        ("1999-01-04", "2010-12-31", "EEK"),
        ("1999-01-04", "2000-12-29", "GRD"),
        ("2000-01-13", "2022-12-30", "HRK"),
        ("1999-01-04", "2014-12-31", "LTL"),
        ("1999-01-04", "2013-12-31", "LVL"),
        ("1999-01-04", "2022-03-01", "RUB"),
        ("1999-01-04", "2006-12-29", "SIT"),
        ("1999-01-04", "2008-12-31", "SKK"),
    )
    for code in codes.split()
}


def _check_pair(day, base, quote):
    if base == quote:
        return
    pair = dict(base=base, quote=quote)
    if base not in _ECB_PERIODS or quote not in _ECB_PERIODS:
        raise IndexQueryError(
            "unsupported_currency_pair",
            "ECB reference rates do not cover this pair.",
            **pair,
        )
    start = max(_ECB_PERIODS[c][0] for c in (base, quote))
    end = min((e for c in (base, quote) if (e := _ECB_PERIODS[c][1])), default=None)
    if end and end < start:
        raise IndexQueryError(
            "unsupported_currency_pair",
            "The ECB currency periods do not overlap.",
            **pair,
        )
    if day < start or (end and day > end):
        raise IndexQueryError(
            "date_out_of_range",
            "Date outside ECB coverage for this pair.",
            start=start,
            end=end,
            **pair,
        )


def _boundary(selector, key):
    ref = dict(
        scope="GLOBAL",
        family="administrative",
        tier="full",
        loc_id=key,
        version=selector["geometry_version"],
        manifest_sha256=selector["global_manifest"],
        access="requires_authorized_artifact",
        filter={"loc_id": key},
        instructions="This identifies the boundary used to select candidates. Access is separate from this query. "
                     "To reproduce the selection, verify the authorized Global Full artifact hash and select loc_id. "
                     "A country or Display shape can differ at the edges.",
    )
    if (
        selector["global_manifest"]
        == "0691bcd3407106591870c6671603179acb3a8ebdf6bc26d0ff7e214ad9840434"
    ):
        ref.update(
            release_id="global_display_20261215",
            path="geometry/global/releases/1.3.0/full/families/administrative/shapes.parquet",
            sha256="2d9be03e1d8afcabf1d0dde60b535d88b5401c50bde47fea74ace3f67b04f68b",
        )
    return ref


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
        raise IndexQueryError(
            "invalid_currency",
            "Choose an unambiguous currency code valid for the request.",
            valid_choices=allowed,
        )
    return next(iter(codes))


def _rate(day, base, quote):
    if base == quote:
        return day, 1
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
    if not data:
        return None
    row = data[0]
    actual = row.get("date")
    try:
        published = date.fromisoformat(actual)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("Invalid FX date") from exc
    if published.isoformat() != actual or actual > day:
        raise RuntimeError("Unexpected FX date")
    if actual < max(_ECB_PERIODS[code][0] for code in (base, quote)):
        return None
    rate = row.get("rate")
    if (
        row.get("base") != base
        or row.get("quote") != quote
        or type(rate) not in (float, int)
        or not math.isfinite(rate)
        or rate <= 0
    ):
        raise RuntimeError("Invalid FX pair")
    return actual, rate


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
        raise IndexQueryError(
            "unsupported_filter",
            "Use one region_ids entry and the filters listed by get_pack. Omit sort.",
        )
    ids, eq, period = (
        filters.get("region_ids"),
        filters.get("equals", {}),
        filters.get("time", {}),
    )
    if not isinstance(ids, list) or len(ids) != 1 or not isinstance(ids[0], str):
        raise IndexQueryError(
            "unsupported_geography",
            "Select exactly one Global Admin 0–2 loc_id or verified alias.",
        )
    if (
        not isinstance(eq, dict)
        or not isinstance(period, dict)
        or set(period) - ({"value", "granularity", "fallback", "max_age"} if pack == "currency_fx" else {"value", "granularity"})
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
    supported = {
        "currency_fx": ("currency_code", "exchange_rate"),
        "global_building_atlas": ("building_files",),
        "cmip6": ("tas",),
    }
    if metric not in supported[pack]:
        raise IndexQueryError(
            "unsupported_metric",
            "Choose a listed metric.",
            valid_choices=list(supported[pack]),
        )
    default_limit = BUILDING_PAGE_SIZE if pack == "global_building_atlas" else 50
    limit, offset = payload.get("limit", default_limit), payload.get("offset", 0)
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
        raise IndexQueryError(
            "unsupported_geography",
            "No Global polygon for this ID. Select a Global Admin 0–2 ID or verified alias.",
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
        execution_type=EXECUTION[pack],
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
        from contracts.observation_semantics import validate_max_age, earliest_period
        validate_max_age(period)
        fallback = period.get("fallback", "previous")
        if fallback not in ("previous", "exact"):
            raise ValueError("Choose previous or exact for time.fallback.")
        if set(eq) - {
            "base",
            "currency",
        }:
            raise IndexQueryError(
                "unsupported_filter",
                "Select currency_code or exchange_rate. Use equals.base and equals.currency for rates.",
            )
        if (
            not isinstance(stamp, str)
            or not re.fullmatch(r"\d{4}-\d\d-\d\d", stamp)
            or period.get("granularity", "daily") != "daily"
        ):
            raise IndexQueryError("invalid_date", "Use one date in YYYY-MM-DD format.")
        try:
            day = date.fromisoformat(stamp)
        except ValueError as exc:
            raise IndexQueryError(
                "invalid_date", "Use a valid calendar day in YYYY-MM-DD format."
            ) from exc
        if day > date.today():
            raise IndexQueryError("date_out_of_range", "Use a date through today.")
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
                raise IndexQueryError(
                    "unsupported_filter", "Omit equals for a complete tender list."
                )
            rows = [dict(loc_id=loc, time=stamp, currency_code=c) for c in codes]
        elif not codes:
            rows = []
        else:
            if len(codes) > 1 and "currency" not in eq:
                raise IndexQueryError(
                    "currency_selection_required",
                    "Choose filters.equals.currency from " + ", ".join(codes),
                    valid_choices=codes,
                )
            base = _code(src, eq.get("base", "USD"))
            quote = _code(src, eq.get("currency", codes[0]), codes)
            result.update(
                base=base,
                quote=quote,
                units=f"{quote} per {base}",
                method="identity"
                if base == quote
                else "ECB via Frankfurter",
                requested_date=stamp,
            )
            _check_pair(stamp, base, quote)
            if offset:
                raise ValueError("A rate returns at most one row. Use offset 0.")
            observation = _rate(stamp, base, quote)
            rows = []
            if observation:
                actual, rate = observation
                # The provider returns the latest published observation on or before
                # the date. Do not carry a rate across a local tender change.
                valid = any(r["code"] == quote and (not r["start"] or r["start"] <= actual)
                            and (not r["end"] or r["end"] >= stamp) for r in src["periods"].get(country, []))
                recent = "max_age" not in period or actual >= earliest_period(stamp, period["max_age"])
                if actual == stamp or (fallback == "previous" and valid and recent):
                    rows.append(dict(loc_id=loc, time=actual, base=base, currency=quote, exchange_rate=rate))
                    result["observation_date"] = actual
                    if actual != stamp:
                        rows[0]["requested_time"] = stamp
                        result["availability_status"] = "previous_available"
                        note = previous_observation(stamp, actual, loc)
                        rows[0].update(fallback_age=note["age"], fallback_age_unit=note["age_unit"])
                        result["warnings"] = [note]
        if not rows:
            result["availability_status"] = (
                "no_exact_date" if codes else "no_currency_coverage"
            )
            if codes:
                result["guidance"] = {
                    "action": "review_date",
                    "message": f"No exchange rate was returned for {stamp}. No other date was substituted. "
                               "Use a different published business date only if the question allows it.",
                }
                if "max_age" in period:
                    result["guidance"]["message"] = f"No rate within {period['max_age']} days on or before {stamp}. No other date was substituted."
    elif pack == "global_building_atlas":
        if eq or period:
            raise IndexQueryError(
                "unsupported_filter", "Select building_files and one region only."
            )
        rows = [
            dict(
                src["tiles"][i],
                url=f"{src['source']}/resolve/{src['revision']}/{src['tiles'][i]['path']}?download=true",
            )
            for i in indices
        ]
        plan = dict(
            component=src["component"],
            terms=src["terms"],
            transfer_bytes=sum(r["bytes"] for r in rows),
            instructions="Before downloading, check geometry.boundary for exact reproduction. For an independent "
                         "clip with your own boundary, check tile bounds in longitude/latitude and report the boundary used. "
                         "Download each url from Hugging Face. Assign EPSG:3857 to the building coordinates even if "
                         "labeled EPSG:4326. Reproject your boundary to EPSG:3857, clip and deduplicate at tile edges.",
        )
    else:
        if set(eq) - {"scenario"}:
            raise IndexQueryError(
                "unsupported_filter", "Only scenario is supported in equals."
            )
        scenario = eq.get("scenario")
        if scenario not in ("ssp245", "ssp585"):
            raise IndexQueryError(
                "unsupported_scenario",
                "Select tas with filters.equals.scenario ssp245 or ssp585.",
                valid_choices=["ssp245", "ssp585"],
            )
        if (
            not isinstance(stamp, str)
            or not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", stamp)
            or not "2015-01" <= stamp <= "2100-12"
            or period.get("granularity", "monthly") != "monthly"
        ):
            raise IndexQueryError(
                "date_out_of_range", "Use one month from 2015-01 through 2100-12."
            )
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
            instructions="Open url with a Zarr client. Select tas at time_index using paired lat[y], lon[x] "
                         "indices across all pages. Subtract 273.15 for °C. For a regional mean, weight each cell "
                         "by its area inside the boundary. Repeat for each month and scenario.",
        )
    selected = rows[offset : offset + limit]
    end = offset + len(selected)
    more = end < len(rows)
    result.update(
        limit=limit, offset=offset, truncated=more, next_offset=end if more else None
    )
    if plan:
        geo["boundary"] = _boundary(selector, key)
        if pack == "global_building_atlas":
            # Retain transfer_bytes as the total for clients of the original release.
            plan.update(
                total_transfer_bytes=plan["transfer_bytes"],
                page_transfer_bytes=sum(row["bytes"] for row in selected),
            )
            if not rows:
                result["availability_status"] = "no_indexed_files"
                plan["instructions"] = "No indexed ODbL tiles overlap this boundary. Building coverage is unknown."
            elif not selected:
                plan["instructions"] = "Offset is past the last file. Omit offset to start again."
            elif more:
                plan["instructions"] += f" Repeat get_data with offset={end} for more links."
            size = plan["transfer_bytes"]
            display_size = f"{size / 1e9:,.2f} GB" if size >= 1e9 else f"{size:,} bytes"
            result["guidance"] = dict(
                action="download_files" if selected else "review_selection",
                message=f"External download only. Showing {len(selected)} of {len(rows)} candidate ODbL "
                        f"tile links ({display_size} total). No buildings were downloaded.",
            )
        else:
            result["guidance"] = dict(
                action="read_zarr",
                message=f"Projection plan only. No temperature values or area weights were retrieved. "
                        f"Read {stamp} ({scenario}) from the CESM2 Zarr store on Google Cloud Storage. "
                        "decoded_chunk_bytes estimates uncompressed data across all pages. Transfer size is unknown.",
            )
        plan.update(
            action="remote_handoff",
            items=selected,
            total_items=len(rows),
            item_count=len(selected),
        )
        result.update(
            query_mode="remote_handoff",
            result_kind="files" if pack == "global_building_atlas" else "cells",
            item_count=len(selected),
            total_items=len(rows),
            rows=[],
            row_count=0,
            total_rows=0,
            next_step=plan,
        )
    else:
        result.update(
            result_kind="rows",
            item_count=len(selected),
            total_items=len(rows),
            rows=selected,
            row_count=len(selected),
            total_rows=len(rows),
        )
    return result
