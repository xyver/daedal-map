# Historical Version Generator changelog

## 1.0.4 - candidate

- Reconstruct current geometry releases in manifest order. For pinned archives, also support the earlier 1.0.3 ZIP layout.

## 1.0.3 (baseline)

- Published baseline. Rebuilds a locked geometry release's `lite`,
  `display_download`, or `detail` download from its manifest and content
  objects, verifying each object and a pinned archive hash.
- Earlier releases did not carry governed patch notes.
