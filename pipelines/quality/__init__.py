"""Great Expectations quality gates between the medallion layers (see README.md)."""

import os

# No usage telemetry from GX; set before great_expectations is first imported.
os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
