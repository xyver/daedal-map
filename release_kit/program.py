"""The program.json contract: what the Launcher needs to install and run a program.

Every program ZIP carries ``program.json`` at its root. The Launcher acts on
the declared kind and start command, never on the product ID, so a program
anyone makes is handled like ours. Example for an MCP service:

    {
      "schema_version": "1.0.0",
      "product": "example-geometry-mcp",
      "title": "Example Geometry MCP",
      "version": "1.0.0",
      "kind": "mcp_service",
      "start": {"command": ["{python}", "server.py", "--host", "{host}", "--port", "{port}"],
                "port": 8123},
      "runtime": {"type": "shared_python", "requirements": "requirements.txt"},
      "uses": {"data_packs": false, "geometry": true}
    }

Start commands may use these placeholders, which the Launcher fills in:
``{python}`` (the shared runtime's interpreter), ``{install_dir}``,
``{data_root}``, ``{host}`` (the address it serves on, 127.0.0.1), and
``{port}``. The command runs from the program's install folder.
"""

from __future__ import annotations

import re
from typing import Any, Iterable

from release_kit.format import ReleaseFormatError, token

PROGRAM_FILE = "program.json"
SCHEMA_VERSION = "1.0.0"
KINDS = {
    "launcher": "the Launcher itself; it updates in place",
    "map_app": "a local map app the Launcher starts and opens in the browser",
    "mcp_service": "a local MCP server the Launcher starts and stops",
    "map_extension": "adds to a map app and opens through it; may also start its own tool",
    "cli_tool": "a command-line program; the Launcher opens its folder",
}
STARTED_KINDS = frozenset({"map_app", "mcp_service"})
RUNTIMES = frozenset({"shared_python", "none"})
PLACEHOLDERS = frozenset({"python", "install_dir", "data_root", "host", "port"})
_PLACEHOLDER = re.compile(r"\{([^{}]*)\}")


def _start_issues(program: dict[str, Any], kind: str, files: set[str] | None) -> list[str]:
    start = program.get("start")
    if start is None:
        return [f"a {kind} program needs start.command"] if kind in STARTED_KINDS else []
    if not isinstance(start, dict):
        return ["start must be an object"]
    issues = []
    command = start.get("command")
    if not isinstance(command, list) or not command or not all(isinstance(part, str) and part for part in command):
        issues.append("start.command must be a non-empty list of strings")
        command = []
    for part in command:
        for name in _PLACEHOLDER.findall(part):
            if name not in PLACEHOLDERS:
                issues.append(f"start.command uses unknown placeholder {{{name}}}")
    port = start.get("port")
    if port is not None and (not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535):
        issues.append("start.port must be a TCP port number")
    if any("{port}" in part for part in command) and port is None:
        issues.append("start.command uses {port}, so start.port is required")
    if kind in STARTED_KINDS and port is None:
        issues.append(f"a {kind} program needs start.port for readiness checking")
    if files is not None:
        scripts = [part for part in command if part.endswith(".py") and "{" not in part]
        issues += [f"start.command runs {script}, which the package does not contain"
                   for script in scripts if script not in files]
    return issues


def _runtime_issues(program: dict[str, Any], files: set[str] | None) -> list[str]:
    runtime = program.get("runtime")
    if not isinstance(runtime, dict) or runtime.get("type") not in RUNTIMES:
        return [f"runtime.type must be one of {sorted(RUNTIMES)}"]
    requirements = runtime.get("requirements")
    if runtime["type"] == "shared_python":
        if not isinstance(requirements, str) or not requirements:
            return ["a shared_python runtime needs runtime.requirements"]
        if files is not None and requirements not in files:
            return [f"runtime.requirements names {requirements}, which the package does not contain"]
    elif requirements is not None:
        return ["runtime.requirements is only for a shared_python runtime"]
    start = program.get("start")
    command = start.get("command", []) if isinstance(start, dict) else []
    if runtime["type"] == "none" and isinstance(command, list) and any(isinstance(part, str) and "{python}" in part for part in command):
        return ["start.command uses {python} without a shared_python runtime"]
    return []


def program_issues(program: Any, files: Iterable[str] | None = None) -> list[str]:
    """Every way a program.json breaks the contract.

    ``files`` is the package's file list; when given, the start script and the
    requirements file must be in it.
    """
    if not isinstance(program, dict):
        return ["program.json is not a JSON object"]
    present = set(files) if files is not None else None
    issues = []
    if program.get("schema_version") != SCHEMA_VERSION:
        issues.append(f"program.json schema_version must be {SCHEMA_VERSION}")
    for field in ("product", "version"):
        try:
            token(program.get(field), field)
        except ReleaseFormatError as exc:
            issues.append(str(exc))
    if not str(program.get("title") or "").strip():
        issues.append("title is required")
    for field in ("description", "info_url"):
        value = program.get(field)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            issues.append(f"{field} must be a non-empty string when provided")
    if isinstance(program.get("info_url"), str) and not program["info_url"].startswith(("https://", "http://")):
        issues.append("info_url must be HTTP or HTTPS")
    kind = program.get("kind")
    if kind not in KINDS:
        return issues + [f"kind must be one of {sorted(KINDS)}"]
    if kind == "map_extension":
        extends = program.get("extends")
        interface = extends.get("interface") if isinstance(extends, dict) else None
        try:
            token(extends.get("product") if isinstance(extends, dict) else None, "extends.product")
            if not isinstance(interface, int) or isinstance(interface, bool) or interface < 1:
                raise ReleaseFormatError("bad interface")
        except ReleaseFormatError:
            issues.append("a map_extension declares extends.product and the extends.interface version it uses")
    elif "extends" in program:
        issues.append("only a map_extension has extends")
    issues += _start_issues(program, kind, present)
    issues += _runtime_issues(program, present)
    uses = program.get("uses", {})
    if not isinstance(uses, dict) or set(uses) - {"data_packs", "geometry"} \
            or not all(isinstance(value, bool) for value in uses.values()):
        issues.append("uses may only set data_packs and geometry to true or false")
    launcher = program.get("launcher", {})
    if not isinstance(launcher, dict) or set(launcher) - {"min_version"}:
        issues.append("launcher may only set min_version")
    elif "min_version" in launcher:
        try:
            token(launcher["min_version"], "launcher.min_version")
        except ReleaseFormatError as exc:
            issues.append(str(exc))
    return issues
