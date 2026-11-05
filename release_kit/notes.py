"""Patch notes: each release's entry from CHANGELOG.md, carried in its manifest.

A changelog lists versions newest first under ``## <version>`` headings; the
heading may add a label, as in ``## 1.2.0 - released (2026-11-05)``. An entry
holds bullets, optionally grouped under ``### Added``, ``### Changed``,
``### Fixed``, ``### Removed``, or any other ``###`` heading; bullets before
the first ``###`` go under ``Changes``. A bullet continues over indented
lines.

The build copies the entry for the version being released into the
manifest's ``notes``, so a changelog across releases can be read from the
manifests alone, and a program release without an entry is refused.
"""

from __future__ import annotations

import re
from typing import Any

from release_kit.format import ReleaseFormatError

CHANGELOG_FILE = "CHANGELOG.md"
DEFAULT_SECTION = "Changes"
_VERSION = re.compile(r"\d+(?:\.\d+)+(?:-[0-9A-Za-z.-]+)?")


def parse_changelog(text: str) -> list[dict[str, Any]]:
    """Every entry in order: version, heading label, summary text, and sections."""
    entries: list[dict[str, Any]] = []
    entry: dict[str, Any] | None = None
    section: str | None = None
    last: list[str] | None = None
    for raw in text.splitlines():
        line = raw.rstrip()
        stripped = line.strip()
        indented = raw[:1] in (" ", "\t")
        if line.startswith("## "):
            match = _VERSION.search(line[3:])
            entry = None
            if match:
                label = line[3:][match.end():].strip().lstrip("-").strip()
                if label.startswith("(") and label.endswith(")") and label.count("(") == 1:
                    label = label[1:-1].strip()
                entry = {"version": match.group(0), "label": label, "summary": [], "sections": {}}
                entries.append(entry)
            section, last = None, None
        elif entry is None or not stripped:
            continue
        elif line.startswith("### "):
            section, last = stripped[4:].strip(), None
        elif stripped.startswith(("- ", "* ")) and not indented:
            last = entry["sections"].setdefault(section or DEFAULT_SECTION, [])
            last.append(stripped[2:].strip())
        elif indented and last:
            last[-1] = f"{last[-1]} {stripped}"
        elif section is None and not entry["sections"]:
            entry["summary"].append(stripped)
    for item in entries:
        item["summary"] = " ".join(item["summary"])
    return entries


def notes_for(text: str, version: str) -> dict[str, Any]:
    """The manifest ``notes`` for ``version``; raises when the entry is missing or empty."""
    matches = [entry for entry in parse_changelog(text) if entry["version"] == version]
    if not matches:
        raise ReleaseFormatError(f"{CHANGELOG_FILE} has no entry for {version}")
    if len(matches) > 1:
        raise ReleaseFormatError(f"{CHANGELOG_FILE} has {len(matches)} entries for {version}")
    notes = {"sections": matches[0]["sections"]}
    for field in ("label", "summary"):
        if matches[0][field]:
            notes[field] = matches[0][field]
    issues = notes_issues(notes)
    if issues:
        raise ReleaseFormatError(f"{CHANGELOG_FILE} entry for {version}: " + "; ".join(issues))
    return notes


def notes_issues(notes: Any) -> list[str]:
    if not isinstance(notes, dict) or not isinstance(notes.get("sections"), dict):
        return ["notes must have sections"]
    sections = notes["sections"]
    if not sections:
        return ["notes must list at least one change"]
    issues = []
    for name, items in sections.items():
        if not str(name).strip():
            issues.append("a notes section needs a name")
        if not isinstance(items, list) or not items or not all(isinstance(item, str) and item.strip() for item in items):
            issues.append(f"notes section {name!r} must list one or more changes")
    for field in ("label", "summary"):
        if field in notes and not isinstance(notes[field], str):
            issues.append(f"notes {field} must be text")
    return issues


def render_changelog(title: str, manifests: list[dict[str, Any]]) -> str:
    """A changelog across releases from their manifests, newest version first."""
    def key(manifest):
        return [int(part) if part.isdigit() else part for part in re.split(r"[.-]", manifest["version"])]

    lines = [f"# {title}", ""]
    for manifest in sorted(manifests, key=key, reverse=True):
        notes = manifest.get("notes") or {}
        label = notes.get("label")
        lines += [f"## {manifest['version']}{f' - {label}' if label else ''}", ""]
        if notes.get("summary"):
            lines += [notes["summary"], ""]
        for name, items in (notes.get("sections") or {}).items():
            if name != DEFAULT_SECTION or len(notes["sections"]) > 1:
                lines += [f"### {name}", ""]
            lines += [f"- {item}" for item in items] + [""]
    return "\n".join(lines).rstrip() + "\n"
