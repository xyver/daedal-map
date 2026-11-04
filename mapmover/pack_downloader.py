"""
Pack artifact staging/downloader helpers.

This module downloads or copies a staged pack artifact into CACHE_DIR so the
runtime can verify it and then install it through the manifest-driven path.

Supported remote formats:
- legacy manifest + per-file data/ staging
- unified geometry contract:
  - current.json -> country releases/<version>/manifest.json -> selected edition -> ZIP
- legacy stable downloadable contract (non-geometry packs only):
  - current.json -> version.json -> pack.zip
"""

from __future__ import annotations

import json
import logging


from .paths import CACHE_DIR


logger = logging.getLogger("mapmover")

PACK_STAGING_ROOT = CACHE_DIR / "pack-staging"


