# Mapping changelog

## 0.1.3

- Read Network startup settings from both current and earlier downloads.

- Use the same DuckDB version as Geometry MCP and Research MCP in the
  Launcher environment. Update Mapping first if dependency setup failed.

## 0.1.2

- Move desktop chat to Launcher and keep the order and cache logic internal.
  Add a compact Map menu and six local MCP tools on the Mapping server.

- Read Global Admin 1 and 2 from the selected local Global release when
  country display files are absent. Viewport indexes need no polygon read.
- Use UTC for animation times, preserve epoch zero and skip unplaced times.
  Keep track positions and polygon snapshots until the next observation.
  Date range queries include the final microsecond of a selected day.

- Load one version of the Mapping entry module throughout the browser and
  initialize Admin Layers when the user enables it. Keep cached parent
  boundaries visible when a more detailed viewport has no rows.
- Recognize administrative packs with multiple numeric levels and apply
  the requested level to their admin_level column.
- Use Mapping's MessagePack catalog and framed chat protocol in mapctl.
  The status command checks the catalog so a website on the same port
  cannot be mistaken for Mapping.

## 0.1.1 - released (2026-10-27)

### Added

- Local Mapping can load an optional, compatible Network expansion and show
  rail, river, and power candidate layers on its existing map.
- Network layers have an in-map open/close action and anchored feature and
  node detail popups. The launcher can open Network directly even when
  automatic start is off.
- Local Mapping defaults to an online basemap with streets and labels; offline
  world map choices remain available.

### Compatibility and limits

- The Mapping ZIP contains no Network implementation or Network data. Mapping
  works without the expansion.
- Network interface version 1 is required for the visual overlay.
