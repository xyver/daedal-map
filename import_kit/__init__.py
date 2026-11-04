"""Shared building blocks for importing geometry and data into DaedalMap.

Every import, check, and release tool uses these modules instead of carrying
its own copy: one hashing implementation, one atomic writer, one schema for
every table, and one set of identity rules. The rules they implement are in
the data redo design; the contributor guide is docs/DATA_PREPARATION.md.

Modules:

- ``hashing``: SHA-256 of files and bytes, stable JSON fingerprints.
- ``atomic_io``: write a file through a temporary path and replace it.
- ``schema``: every table's columns, types, nullability, and sort order.
- ``ids``: ``loc_id`` composition and the identity rules checked at write time.
- ``time``: periods, historical years, ISO weeks, and labels; the JavaScript
  twin is ``static/modules/shared/time.mjs``.
"""
