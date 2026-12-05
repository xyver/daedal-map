# Mapping

Program changes: [Mapping changelog](CHANGELOG.md).

Mapping is the base interactive map program. Its implementation currently spans
root `app.py`, `mapmover/`, `static/`, `templates/`, and shared root modules.
This folder is its source entry; moving the runtime here requires preserving
the hosted app and local launch/import paths. The Mapping source export must
include its runtime closure, renderer assets, local dependency profile, and
project reopen check. The optional AI extension is owned separately in
[`tools/ai/`](../ai/README.md).

Current source-run instructions: [repository README](../../README.md#run-it-yourself).

## Local CLI

With `python app.py` running on port 7000, use the shared app routes from a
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

`ask` prints the same streaming progress stages as the browser and then the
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
