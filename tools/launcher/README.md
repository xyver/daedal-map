# DaedalMap Launcher

Program changes: [Launcher changelog](CHANGELOG.md).

For the custom program, data, geometry, and Network work still to implement,
see the [custom work requirements](../../docs/custom-work/README.md).

This is the public source for the Windows launcher. The portable ZIP contains
`DaedalMapLauncher.exe`, `_internal/`, and `uv.exe`. On first use it creates
`launcher-data/` beside the EXE. Installed programs, managed Python
environments, settings, logs, and data stay there by default. Settings can
move the data library to another location.

## AI Chat

Install Mapping, Geometry MCP or Research MCP to show **AI Chat**. Select
Codex or Claude. The launcher looks for an existing CLI. If missing, **Install
guide** opens the provider's instructions. Sign in through the provider and
select **Refresh**. No separate DaedalMap AI package is required.

Open Mapping or start the local services you need from this tab. To choose
between several open maps, focus the desired map before returning to chat.
Type a request and press Enter. Shift + Enter starts another line. **Stop**
cancels the current turn. **New chat** or changing providers starts a fresh
conversation. The launcher keeps its transcript in memory. The provider CLI
can retain sessions under its own settings.

Only local DaedalMap MCP endpoints are configured for these turns. There is
no automatic fallback to hosted DaedalMap data. Prompts and tool results
go to your AI provider, whose subscription limits still apply. Use Mapping
directly to keep data out of an AI conversation.

### Adding a provider

The chat window uses the provider registry in `agent_chat.py`. For a new
CLI, register an adapter for executable discovery, installation guidance,
account status, login, a restricted MCP command and event decoding. The
current runner expects JSON lines on stdout and UUID session IDs. Keep the
loopback endpoint checks and explicit tool lists in the shared runner.
An API-only model or a local inference server would need a transport that
handles tool calls and session state. Mapping uses the same MCP contract
regardless of provider.

## Install data from the catalog

Starting with Launcher 0.1.8, refresh the store to pick up new data releases.
The data list comes from the [live install catalog](https://app.daedalmap.com/api/v1/catalog/install).
Only packs with a current downloadable release appear. Program and geometry
cards still come from the Downloads storefront.

Select **Install** or **Update** to fetch individual Full files. Launcher
checks each file's size and SHA-256 before switching the shared library to
the selected build. If a transfer or verification fails, refresh the catalog
and retry. The previous installation stays available. A saved data list
can be viewed offline, but downloading new files requires a connection.

**Import Data ZIP** accepts a matching, complete single ZIP. For packs
offered in several parts, use **Install** to get the complete file set.

## Local files

In Settings, **Open Data Folder** opens `launcher-data/runtime/data` by default.
Drop a folder containing Parquet files there. The launcher detects changes and
offers **Update Catalog**; the same action is always available in Settings.
Folders with `metadata.json` retain their source details, while a plain
top-level Parquet folder gets a basic local research entry. Restart Mapping if
it is already running when the catalog changes.

The launcher defaults to DaedalMap release and Store checks. **Settings >
Launcher connection > Switch to Local Custom** copies installed Mapping and any
installed Network expansion into `launcher-data/custom/` when no source link
is saved. Source links take priority in Local Custom, so edits can be tested
without rebuilding program ZIPs. It stops DaedalMap release and Store
checks. Installed programs, data packs, and geometry remain visible from the
same library in both modes; Local Custom shows installed items without remote
update actions. Switching modes offers **Restart now** or **Later**. Link an
editable Mapping checkout or install Mapping while connected before entering
Local Custom. A different
`--library-root` creates a separate library, regardless of connection mode.

Programs has **Cloud** and **Installed** views like Data and Geometry. Cloud
shows published program downloads and updates; Installed shows installed
releases and editable source links. Local Custom opens Installed and disables
Cloud, while Connected allows switching between both views.

For source development, create a Python environment with the Mapping runtime
requirements and run:

```powershell
python tools/launcher/launcher.py --local-source
```

`--local-source` is a developer override that runs the repository checkout;
the normal launcher setting uses the self-contained portable folder. The
source launcher looks for `.venv/Scripts/python.exe` in this checkout or a
parent directory. `--library-root PATH` selects an isolated launcher library.
For a source trial without a command window, point a Windows shortcut at the
same environment's `pythonw.exe` and pass
`tools/launcher/launch_gui.py --library-root "<launcher-data>"` as its arguments.
Startup failures are written to `launcher-data/runtime/logs/launcher-startup.log`
and shown in a small error dialog. Mapping server errors are kept in
`launcher-data/runtime/logs/runtime.stderr.log`. Run `launcher.py` with
`python.exe` when a live diagnostic console is useful. Packaged launcher ZIPs
already use a windowed executable.
When the source launcher runs an installed release, it looks for `uv.exe` in
that library. Connected source launchers install the pinned helper there if it
is missing. For an offline setup, run
`python tools/launcher/bootstrap_source_uv.py --library-root "<launcher-data>" --wheel "<uv-wheel>"`.
`uv_pin.json` records the tested version and checksums; the launcher build
checks the supplied executable against that pin. Upstream uv releases do not
silently change an installed launcher.

To show an editable Network checkout in **Programs** before publishing it,
create `launcher-data/local-programs/daedalmap-network/program.json`:

```json
{"product": "daedalmap-network", "source_root": "C:/path/to/checkout-containing-network"}
```

The source folder must contain `network/extension.json`,
`network/app/mapping_extension.py`, and `network/spreadsheet_editor.py`.
Select **Switch to Local Custom** in Settings and restart the launcher after
adding the manifest. Network appears as **Local source** with **Open with
Mapping** and **Open Network Editor**. The first button opens Network on
Mapping's map, even when **Start with Mapping** is off, and is disabled until
Mapping is available. The editor button starts a
standalone, non-map spreadsheet at `http://127.0.0.1:8124/`. It reads
validated packs from the Network checkout and stores draft Parquet edits under
`launcher-data/runtime/data/networks/editor_drafts/`. Restart Mapping after
Python changes to its Network adapter; restart the editor after changes to its
server. Connected mode uses packaged releases instead.

For the Network controls to appear in Local Custom, also link a compatible
Mapping checkout at `launcher-data/local-programs/daedalmap-mapping/program.json`
using product `daedalmap-mapping` and a `source_root` containing `app.py` and
`requirements.txt`. Mapping 0.1.1 includes the Network UI hook; earlier 0.1.0
installations need an update for the map overlay. The spreadsheet editor runs
without Mapping. Both links remain saved
across mode switches; neither creates a ZIP. A compatible installed Network
program also shows **Open Network Editor** in Programs > Installed and reads
packs from `launcher-data/runtime/data/networks/packs/`.

Run the launcher tests with `python -m pytest -q tools/launcher`. Build a
Windows test ZIP with `build_launcher.ps1 -BuildPython <python.exe> -UvExe
<uv.exe> -OutputRoot <output-directory>`; the script verifies the pinned uv
helper before bundling. Publication credentials, release staging, and hosted
promotion remain separate from this public source tree.
