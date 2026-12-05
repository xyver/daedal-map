# Local AI expansion

This optional Software program supplies provider access and the Explore model
tool loop to the shared Mapping chat/order runtime. Mapping owns catalog selection, preprocessing, tools,
validated orders, data queries, and map display. AI supplies provider access;
it never changes the active catalog or map action contract.

`extension.json` declares Mapping interface 1. The current candidate supports
Anthropic. OpenAI and OpenRouter adapters, the browser AI Setup form, and
advanced prompt controls are subsequent work. Hosted Explore uses the same
transport with its environment provider configuration.

The launcher passes the verified installed program root as
`DAEDALMAP_AI_EXTENSION_ROOT` when starting a local Mapping runtime. A local
source trial can set `DAEDALMAP_AI_SOURCE_ROOT` to the parent of this `ai`
folder. The Mapping ZIP excludes `tools/ai`; build a separate local candidate:

```powershell
python tools/ai/build_candidate.py --output-root $env:TEMP\daedalmap-ai-candidate --version 0.1.0-dev
```

The candidate follows the unified `downloadable/software/daedalmap-ai` path.
This command writes a local ZIP and manifest only; it does not publish.

Provider keys live in the Mapping `STATE_DIR` under `ai/provider_keys.dpapi`.
Windows DPAPI binds the ciphertext to the current Windows user. The key never
goes in a project, ZIP, browser storage, or API response. Until the AI Setup
form is built, configure the key in an interactive terminal using the same
`STATE_DIR` that the launcher gives Mapping:

```powershell
$env:STATE_DIR = 'C:\path\to\launcher-data\runtime\state'
python -m ai.cli set-key --provider anthropic
python -m ai.cli status
python -m ai.cli delete-key --provider anthropic
```

Run those commands with the AI program root on `PYTHONPATH` or from its
installed directory. The key prompt does not echo input. Local chat clearly
reports a missing install or key. Provider calls can send a question and
relevant installed-catalog context to the chosen provider. Restart Explore Map
after installing or updating the AI program so its verified root is passed to
the Mapping process.
