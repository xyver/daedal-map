"""Display Marine water-body names without changing source identity strings."""

from __future__ import annotations

from typing import Any


_LOWERCASE_CONNECTORS = {"and", "at", "by", "for", "in", "of", "on", "the", "to"}


def present_marine_name(name: Any, family: str) -> tuple[Any, str | None]:
    """Return a readable name and the original when an uppercase name changes."""
    if family != "water_body" or not isinstance(name, str):
        return name, None
    letters = [character for character in name if character.isalpha()]
    if not letters or not all(character.isupper() for character in letters):
        return name, None
    words = name.title().split(" ")
    display = " ".join(
        word.lower() if position and word.lower() in _LOWERCASE_CONNECTORS else word
        for position, word in enumerate(words)
    )
    return (display, name) if display != name else (name, None)
