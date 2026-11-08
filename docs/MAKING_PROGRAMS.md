# Making a program for the DaedalMap Launcher

The Launcher installs and runs any program that follows two rules: the
program's ZIP carries a `program.json` describing it, and the ZIP is released
in the DaedalMap release format. The `release_kit` package in this repository
does both checks the same way the Launcher does, so a release that passes
`release_kit.verify` installs.

The kit needs only the Python standard library (3.10 or newer).

## Communication format

If your program exposes an internal HTTP API, use `application/msgpack` for
request bodies, responses, and errors, including its browser UI and any
Mapping adapter. Keep JSON for an explicit external protocol or published
file format, such as MCP JSON-RPC, `program.json`, release manifests, GeoJSON
files, or STAC. Serve HTML and static assets with their normal media types.

## 1. Describe the program

Put `program.json` in the folder that becomes your ZIP's root:

```json
{
  "schema_version": "1.0.0",
  "product": "example-geometry-mcp",
  "title": "Example Geometry MCP",
  "version": "1.0.0",
  "kind": "mcp_service",
  "start": {
    "command": ["{python}", "server.py", "--data-root", "{data_root}", "--host", "{host}", "--port", "{port}"],
    "port": 8123
  },
  "runtime": {"type": "shared_python", "requirements": "requirements.txt"},
  "uses": {"geometry": true}
}
```

| Field | Meaning |
|---|---|
| `product` | Your program's ID: letters, digits, `.`, `_`, `-`. Pick one that will not clash, such as your own prefix |
| `version` | Must equal the release version. The Launcher offers an update when it goes up |
| `kind` | `mcp_service` (the Launcher starts and stops it), `map_app` (started and opened in the browser), `map_extension` (adds to a map app; `extends` names the app and the interface version it uses), `cli_tool` (the Launcher opens its folder) |
| `start.command` | What the Launcher runs, from your install folder. Placeholders: `{python}`, `{install_dir}`, `{data_root}`, `{host}`, `{port}` |
| `start.port` | Required when the command uses `{port}` |
| `runtime` | `shared_python` with a `requirements` file installed into the Launcher's shared Python, or `none` |
| `uses` | Set `data_packs` or `geometry` to `true` if the program reads them |
| `launcher.min_version` | Optional: the oldest Launcher it works with |

Check it:

```
python -c "import json; from release_kit.program import program_issues; print(program_issues(json.load(open('program.json'))))"
```

An empty list means it meets the contract.

## 2. Write the patch notes

Put `CHANGELOG.md` beside `program.json`, newest version first. Every
release needs an entry for its version; the build refuses one without it and
copies the entry into the release manifest, so the history can be read from
the releases themselves:

```markdown
# Example Geometry MCP changelog

## 1.0.0 - released (2026-11-05)

### Added

- Serves geometry tools over local MCP.

### Fixed

- Port conflicts are reported instead of failing silently.
```

Use `### Added`, `### Changed`, `### Fixed`, `### Removed`, or any other
`###` heading; bullets without a heading are filed under Changes. Keep every
older entry.

## 3. Build the release

```
python -m release_kit.build path/to/your/folder releases/example-geometry-mcp \
    --package-id example-geometry-mcp --profile program --version 1.0.0
```

This writes:

```
releases/example-geometry-mcp/stable/current.json
releases/example-geometry-mcp/stable/1.0.0/manifest.json
releases/example-geometry-mcp/stable/1.0.0/example-geometry-mcp-1.0.0.zip
```

The ZIP is deterministic, so the same folder always gives the same bytes. A
released version cannot be rebuilt with different content; release a new
version instead.

## 4. Check it

```
python -m release_kit.verify releases/example-geometry-mcp
```

It checks the pointer against the manifest's hash, the manifest against the
ZIP's size and hash, every file in the ZIP against the manifest's inventory,
`program.json` against the contract, and the patch notes against the ZIP's
changelog.

## 5. Share it

Serve the `releases/<product>/` folder from any static host, or give people
the ZIP: the Launcher's import option installs a ZIP through the same
checks.

Data packs use the same format with `--profile data`; see the data
preparation guide for what goes inside a pack.
