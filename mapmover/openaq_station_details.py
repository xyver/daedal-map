"""On-demand OpenAQ station details for the private WIP Ops overlay.

The two-hour collector deliberately stores a compact, six-pollutant location
index.  This module fetches fuller metadata only after an operator selects one
OpenAQ location, avoiding a global provider/licence enrichment pull.
"""
from __future__ import annotations

import json
import threading
import time


API_ROOT = "https://api.openaq.org/v3"
DETAIL_CACHE_SECONDS = 15 * 60
_CACHE_LOCK = threading.Lock()
_DETAIL_CACHE: dict[int, tuple[float, dict]] = {}


