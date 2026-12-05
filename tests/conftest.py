"""Keep local tests from emitting runtime telemetry."""

import os

# Never inherit a developer control-plane token and enqueue real telemetry.
os.environ["QA_DISABLE_RUNTIME_ANALYTICS"] = "1"
