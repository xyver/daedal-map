"""``loc_id`` composition and the identity rules checked at write time.

A ``loc_id`` is built from columns, never typed:

    loc_id = parent_loc_id + "-" + [system + "-"] + code

The rules are in the data redo design (Identity). This module composes IDs,
derives a code from a publisher's native code, and checks a ``places`` table
against the identity rules. System tokens are found by registry lookup, never
by pattern, so the caller passes the unit's registered tokens.
"""

from __future__ import annotations

import re
import unicodedata
from collections import Counter
from dataclasses import dataclass
from typing import Iterable, Mapping

SEGMENT = re.compile(r"^[A-Z0-9]+$")
ISO3 = re.compile(r"^[A-Z]{3}$")
WORLD_UNITS = ("GLOBAL", "MARINE")
SPINE_FAMILY = "administrative"
MARINE_SPINE_FAMILY = "water_body"


def segments(loc_id: str) -> list[str]:
    return loc_id.split("-")


def is_segment(value: str | None) -> bool:
    return bool(value) and SEGMENT.fullmatch(value) is not None


def drop_last_segment(loc_id: str) -> str | None:
    """The spine parent of a spine ID; None for a single-segment ID."""
    head, separator, _ = loc_id.rpartition("-")
    return head if separator else None


def compose_loc_id(parent_loc_id: str | None, system: str | None, code: str) -> str:
    """Compose an ID from its columns, rejecting parts the ID cannot hold."""
    if not is_segment(code):
        raise ValueError(f"code must be one segment of A-Z and 0-9: {code!r}")
    if system is not None and not is_segment(system):
        raise ValueError(f"system token must be one segment of A-Z and 0-9: {system!r}")
    if parent_loc_id is None:
        if system is not None:
            raise ValueError("a place without a parent cannot carry a system token")
        return code
    return f"{parent_loc_id}-{system}-{code}" if system else f"{parent_loc_id}-{code}"


def code_from_native(native_code: str) -> str:
    """Map a native code to the allowed character set.

    Uppercase, fold accents, and drop every other character, so ``5350001.01``
    becomes ``535000101`` and ``2a`` becomes ``2A``. The native code is kept
    unchanged in ``native_code`` and as an alias. Dropping characters can make
    two codes equal; ``check_places`` catches the resulting duplicate IDs.
    """
    folded = unicodedata.normalize("NFKD", str(native_code)).upper()
    code = "".join(ch for ch in folded if "A" <= ch <= "Z" or "0" <= ch <= "9")
    if not code:
        raise ValueError(f"native code has no allowed characters: {native_code!r}")
    return code


def strip_parent_code(native_code: str, parent_native_code: str) -> str:
    """The place's own code from a scheme that embeds its parent's digits.

    Only for schemes declared to embed the parent (FIPS county ``51059`` under
    state ``51`` gives ``059``). A code that does not start with its parent's
    code is a source or binding error, not something to guess around.
    """
    if not native_code.startswith(parent_native_code) or len(native_code) <= len(parent_native_code):
        raise ValueError(f"{native_code!r} does not extend its parent's code {parent_native_code!r}")
    return native_code[len(parent_native_code):]


def with_reuse_ordinal(code: str, ordinal: int) -> str:
    """The code for the n-th holder of a reused code: ``01``, ``01R2``, ``01R3``.

    The ordinal comes from the edition diff gate ledger, first holder in time
    first; it is never a year or a hash.
    """
    if ordinal < 1:
        raise ValueError("reuse ordinals start at 1")
    return code if ordinal == 1 else f"{code}R{ordinal}"


def unit_roots(unit: str) -> str:
    """Describe which first segments a unit's IDs may start with."""
    if unit == "GLOBAL":
        return "GLOBAL or an ISO3 code"
    return unit


def root_belongs_to_unit(loc_id: str, unit: str) -> bool:
    """Every ID starts with its unit's ISO3, GLOBAL, or MARINE.

    ``GLOBAL``'s Admin 0 places are the ISO3 codes, so its IDs start with an
    ISO3 code or with ``GLOBAL`` itself.
    """
    root = segments(loc_id)[0]
    if unit == "GLOBAL":
        return root == "GLOBAL" or ISO3.fullmatch(root) is not None
    return root == unit


def is_unit_top(loc_id: str, unit: str) -> bool:
    """Places that carry no parent: the unit's own top place.

    In ``GLOBAL`` each ISO3 Admin 0 place is also parentless, because its ID
    is the bare ISO3 code.
    """
    if loc_id == unit:
        return True
    return unit == "GLOBAL" and ISO3.fullmatch(loc_id) is not None


def format_problems(loc_id: str, unit: str) -> list[str]:
    """String-level checks that need no other rows."""
    problems = []
    parts = segments(loc_id)
    if any(part == "" for part in parts):
        problems.append("empty segment")
    bad = [part for part in parts if part and not SEGMENT.fullmatch(part)]
    if bad:
        problems.append(f"segments outside A-Z, 0-9: {bad[:3]}")
    if parts[0] and not root_belongs_to_unit(loc_id, unit):
        problems.append(f"root {parts[0]!r} is not {unit_roots(unit)}")
    return problems


@dataclass(frozen=True)
class IdentityIssue:
    loc_id: str | None
    rule: str
    detail: str


def check_places(
    rows: Iterable[Mapping],
    unit: str,
    *,
    tokens: Mapping[str, str] | None = None,
    placeholder_codes: Iterable[str] = (),
) -> list[IdentityIssue]:
    """Check a unit's ``places`` rows against the identity rules.

    ``tokens`` maps each registered system token of the unit to its family.
    When given, every ``system`` must be registered under the row's family.
    ``placeholder_codes`` lists codes that mean "outside the country" or "not
    stated" in this unit's schemes; they are not places.
    """
    rows = list(rows)
    issues: list[IdentityIssue] = []
    placeholders = set(placeholder_codes)
    counts = Counter(row["loc_id"] for row in rows)
    issues += [IdentityIssue(loc_id, "unique", f"{count} rows")
               for loc_id, count in counts.items() if count > 1]
    known = set(counts)
    spine_ids = {row["loc_id"] for row in rows if row.get("system") is None}

    for row in rows:
        loc_id, parent = row["loc_id"], row.get("parent_loc_id")
        system, code, family = row.get("system"), row.get("code"), row.get("family")

        for problem in format_problems(loc_id, unit):
            issues.append(IdentityIssue(loc_id, "format", problem))
        try:
            recomposed = compose_loc_id(parent, system, code)
        except ValueError as error:
            issues.append(IdentityIssue(loc_id, "compose", str(error)))
            recomposed = None
        if recomposed is not None and recomposed != loc_id:
            issues.append(IdentityIssue(loc_id, "compose", f"columns compose {recomposed!r}"))

        if parent is None:
            if not is_unit_top(loc_id, unit):
                issues.append(IdentityIssue(loc_id, "parent", "no parent, but not the unit's top place"))
        elif parent not in known:
            issues.append(IdentityIssue(loc_id, "parent", f"parent {parent!r} not in places"))

        if system is None:
            spine_family = MARINE_SPINE_FAMILY if unit == "MARINE" else SPINE_FAMILY
            if family != spine_family:
                issues.append(IdentityIssue(loc_id, "system", f"no system token outside the spine (family {family!r})"))
            # MARINE is a shapeless unit root at -1; its nine water roots are Admin 0.
            expected_level = len(segments(loc_id)) - (2 if unit == "MARINE" else 1)
            if row.get("level") != expected_level:
                issues.append(IdentityIssue(loc_id, "level",
                                            f"spine level {row.get('level')!r}, segment count gives {expected_level}"))
        else:
            if tokens is not None:
                registered = tokens.get(system)
                if registered is None:
                    issues.append(IdentityIssue(loc_id, "token", f"system {system!r} not registered in {unit}"))
                elif registered != family:
                    issues.append(IdentityIssue(loc_id, "token",
                                                f"system {system!r} is registered under {registered!r}, row family {family!r}"))
            if parent is not None and f"{parent}-{system}" in spine_ids:
                issues.append(IdentityIssue(loc_id, "token", f"system {system!r} equals a spine code under {parent!r}"))

        if code in placeholders:
            issues.append(IdentityIssue(loc_id, "placeholder", f"code {code!r} is a placeholder, not a place"))
    return issues


_YEAR_RUN = re.compile(r"(18|19|20)\d\d")


def check_token_registry(
    tokens_by_unit: Mapping[str, Mapping[str, str]],
    *,
    reviewed_numbered_tokens: Iterable[str] = (),
) -> list[IdentityIssue]:
    """Registry rules on the tokens themselves.

    Each token is one A-Z, 0-9 segment, and an edition year never appears in
    one. A token whose agency scheme name carries a number that looks like a
    year passes only when listed in ``reviewed_numbered_tokens``. Uniqueness
    within a unit holds by construction: each unit maps a token to one family.
    """
    reviewed = set(reviewed_numbered_tokens)
    issues: list[IdentityIssue] = []
    for unit, tokens in tokens_by_unit.items():
        for token in tokens:
            if not is_segment(token):
                issues.append(IdentityIssue(None, "token", f"{unit} token {token!r} is not one A-Z, 0-9 segment"))
            elif _YEAR_RUN.search(token) and token not in reviewed:
                issues.append(IdentityIssue(None, "token", f"{unit} token {token!r} carries a year-like number"))
    return issues
