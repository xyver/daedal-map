# Mapping

Program changes: [Mapping changelog](CHANGELOG.md).

Mapping is the base interactive map program. Its implementation currently spans
root `app.py`, `mapmover/`, `static/`, `templates/`, and shared root modules.
This folder is its source entry; moving the runtime here requires preserving
the hosted app and local launch/import paths. The Mapping source export must
include its runtime closure, renderer assets, local dependency profile, and
project reopen check. Launcher AI Chat uses the built-in Mapping MCP. It
does not require the separate embedded provider extension in
[`tools/ai/`](../ai/README.md).

Current source-run instructions: [repository README](../../README.md#run-it-yourself).

## Desktop map controls

Open Explore through the Launcher. The **Map** menu offers two ten-year
disaster presets and a local view link. Overlays, popups and playback work
without an AI account. The local viewer keeps the order and cache machinery
behind the map. Hosted Explore retains its chat and order sidebar.

The same single-process Mapping server exposes Streamable HTTP at
`/mcp/mapping` in local wrapper mode. No extra executable or port is needed.
Use the Launcher's loopback origin, normally `http://127.0.0.1:7000`.
Only connect trusted local clients. The endpoint does not authenticate other
processes running on the same computer.

- Focus the desired Explore tab, then use `get_map_state` to inspect its
  camera, active sources, timeline and available overlay IDs.
- Use `set_map_view`, `set_map_time`, `show_map_data`, `set_map_overlay`
  or `load_disasters`. Mapping loads the records directly and reports the
  viewer state after the action. Tiles can continue painting afterwards.
- If a command times out, inspect the map before retrying. The server
  never automatically replays commands. Closing the tab detaches it.

## Local CLI

With Mapping running on port 7000, use the shared app routes from a
second terminal:

```powershell
python tools/mapping/mapctl.py status
python tools/mapping/mapctl.py packs
python tools/mapping/mapctl.py pack world_factbook --filter population
python tools/mapping/mapctl.py logs --kind conversations --tail 5
python tools/mapping/mapctl.py ask "what data do you have for Africa?"
python tools/mapping/mapctl.py view --pack-id earthquakes
python tools/mapping/mapctl.py view --source-id world_factbook --metric population --year 2020
```

The CLI uses the same MessagePack catalog and framed chat responses as
the browser. The status command verifies the catalog route. It does not
check the availability of each pack's local files.

`ask` requires a configured chat provider and prints the same streaming progress stages as the browser and then the
structured final response. It keeps the last 10 chat messages in a local CLI
history file so follow-up questions have the same recent context as the browser;
`--reset-history` starts a new conversation and `--history-file` selects a
different local file. `pack` reads the app-visible pack detail and lists metric
IDs, names, and available years; `--filter` narrows that list. `view` opens the app's existing pack/source default
or versioned Explore share-state URL; use `--print-only` to return the link for
an agent or script. `--base-url` selects another local app port.

The current handoff opens a view in a browser tab. A future live-tab control
channel needs an applied-state acknowledgement from the browser; the CLI does
not claim that opening a URL changed a tab that was already open. Keep that
channel on the same validated order and display contracts.

## Local resource policy

The server selects the installed profile in `mapmover/resource_policy.py` for
direct loopback requests to a local runtime. Hosted execution remains the
default. Browser flags select controls only. They cannot grant local access.

Explore's standard ten-year disaster view and the local **Load more disasters
(10 years)** option use the same endpoints, caches and timeline. The denser
preset lowers the default earthquake, wildfire and tornado thresholds. The
report lists the effective filters and the counts and years in each response.
The selected window can extend beyond a source's last observation.

For local files, explicit limits and filters still apply. Unbounded display
requests can exhaust memory. Narrow the time or place if rendering slows down.
External providers keep their own quotas. Cache eviction and input validation
remain active.

### Local layers and time coverage

Explore reads the selected local catalog. For state and county maps, install
the matching country's Display geometry alongside the data. The mapper
prefers the simplified display shapes for those layers. Points, lines and
polygons support feature popups.

The ocean temperature overlay uses locally installed scene dates. Air
Temperature (legacy grid) requires the separate legacy raster files. The
ERA5 Historical Climate Archive supplies regional values keyed by loc_id
and cannot supply those raster frames. The timeline follows the installed
frames, which can have different intervals.
