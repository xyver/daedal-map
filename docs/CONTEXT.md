# Public redo branch context

Redo is intended to **replace main**, with intentionally independent history.
Old design decisions and backward compatibility are not constraints here. Keep
useful product requirements, choose better implementations, and use main's later
fixes as evidence to review selectively before replacement cutover.

This public `redo` branch and the sibling private `redo` branch are experiments toward the same result: a cleaner, smaller, better-performing DaedalMap. Neither branch has a fixed architecture or a checklist that defines when experimentation is done. Keep a change when it proves useful in real product behavior and maintainability; revise or discard it when it does not.

## How the two branches are being shaped

| Branch | Main approach | Shared outcome |
|---|---|---|
| Public `county-map/` | Subtract unused code and compatibility paths, consolidate duplicated routes and helpers, and simplify the runtime and programs. | Fewer paths to understand and maintain, with working product behavior. |
| Private `county-map-private/` | Bring over old code only when a redo experiment or adopted path proves it worth keeping; build and discard new trials freely. | A small, purposeful set of builders and services that support the chosen public product. |

Optimization means less code and fewer special cases where possible, along with acceptable performance on real data. It is not a mandate to preserve the current design or to implement every idea in the planning documents. Tests and measurements help compare alternatives; release checks are chosen for a specific publication candidate.

## Shared app and MCP runtime

The app is another consumer of the shared source, identity, artifact-resolution
and query runtime. Keep map rendering/interaction in the app and admission/auth
in the transport boundaries. Do not create a second app filesystem layout or
copy old main compatibility paths. Explore metric queries and installed Research
source specs now share the runtime builder/engine. Global Display, identity names
and shared bounds now resolve through one catalog-selected, manifest-pinned reader;
metadata reads use the identity and bounds tables without opening Display WKB;
WKB conversion belongs to the rendering adapter. The coordinated catalog still
needs to publish that selector. Check main's dirty working
tree for existing solutions whenever a defect is found. Current verification
and remaining gaps live in the private Redo working notes below.

## Current checkpoint and next work

The next focused session is Marine geometry preparation. Public Redo's shared
query, Global geometry, auth bridge, and source-catalog slices are verified by
automated checks; this is not final cutover acceptance. Source paths, metadata,
and reference files now use the selected catalog, with WIP/published and
local/cloud caches kept separate. Main has the equivalent focused bug repairs.

See the [current checkpoint and Marine handoff](../../county-map-private/docs/REDO_STATUS.md#current-checkpoint-and-next-session-2026-11-26)
for exact results and remaining work. Continue public fixes driven by Marine
consumer tests. General public cleanup can resume afterward. Manual login,
visual and customer-install checks stay at the end; no release is authorized by
the local smoke. Fix confirmed shared defects in both main and Redo, while
keeping Redo's structural rewrites separate.

## Where to start

- [Private redo context](../../county-map-private/docs/CONTEXT.md): workspace map and document roles.
- [Redo working notes](../../county-map-private/docs/REDO_STATUS.md): current experiments, findings, and available checks.
- [Suggested data design](../../county-map-private/docs/importing/data_redo_design.md): the best developed option so far, open to revision.
- [Possible publication changes](../../county-map-private/docs/importing/redo_publication_changes.md): source and code inventory under that option.

The root [README](../README.md) describes the product and its public interfaces. The private `main` checkout retains older operational records and experiments for reference.
