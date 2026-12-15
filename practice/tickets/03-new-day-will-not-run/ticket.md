# Dagster refuses the new day of data

Hi team,

Our source delivered 8 December and I appended it to
`seeds/temperatures.csv` (tail attached, same format as every other day).
`make backfill DAYS=2026-12-08` fails straight away with "Could not find a
partition", before any run starts. The UI's partition bar also still stops at
the 7th.

My guess is that Dagster caches the list of partitions somewhere. I already
restarted `make dev` and ran `uv run dg check defs` (it passes). We also moved
from Polars 1.x to 2.x last month, in case that matters for reading the dates.

Is there a cache to clear, or a command to make Dagster pick up new days?

Attached: the backfill output, the tail of the CSV, and the top of
`defs/landing/temperatures.py`.

Thank you!
