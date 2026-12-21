# Launcher changelog

## 0.1.9

- Install pinned reference files under the same versioned country paths used by hosted geometry. Research MCP can read these files through the shared local geometry catalog.
- Preserve existing GIS folders and earlier releases. Reject conflicting files and older selections.

## 0.1.8

- Discover current downloadable data packs from the live catalog. Refresh the list after a publication to see new releases.
- Download Full files directly into the shared library and check each file against its published hash.

## 0.1.7

- Add AI Chat for existing Codex and Claude Code installations. Connect
  Launcher-managed Mapping, Geometry and Research over loopback. Keep CLI
  account management with the provider and isolate each session's tools.

## 0.1.6 - released (2026-10-27)

### Added

- **Programs** has Cloud and Installed views. Local Custom shows editable
  source links and installed programs in the same launcher library.
- Network's local source card opens its Mapping overlay or standalone
  spreadsheet. An installed Network program can also open the spreadsheet.
- Network is identified as an expansion. **Open with Mapping** requires Mapping;
  **Open Network Editor** remains available without it. About explains both uses.
- The default online basemap has streets and labels; the built-in and detailed
  offline world maps remain selectable.

### Changed

- The Connected/Local Custom setting uses one switch with a restart prompt.
- The header identifies Local Custom with one colored status badge.
- Data folder changes can be reviewed and indexed through **Update Catalog**.
- Source launcher runtime setup uses the pinned `uv 0.13.5` helper.

### Compatibility and limits

- The spreadsheet editor runs without Mapping. The Network map requires a
  compatible Mapping program and Network interface version 1.
