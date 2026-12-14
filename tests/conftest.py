"""Keep Prefect (when installed) out of the user's home directory and quiet:
a throwaway PREFECT_HOME and no telemetry, unless the caller set them. Runs
before any test module imports prefect."""

import os
import tempfile

os.environ.setdefault("PREFECT_HOME", tempfile.mkdtemp(prefix="prefect_home_"))
os.environ.setdefault("PREFECT_SERVER_ANALYTICS_ENABLED", "false")
os.environ.setdefault("DO_NOT_TRACK", "1")
