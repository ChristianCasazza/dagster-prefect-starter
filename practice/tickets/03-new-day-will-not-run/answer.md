# Answer: the partitions definition ends on 7 December

## Diagnosis

There is no cache. The partitions are computed from the definition every
time the code loads, and the definition stops the day before `end_date`:

```
DAYS = dg.DailyPartitionsDefinition(start_date="2026-12-01", end_date="2026-12-08")
```

`end_date` is **exclusive**, so the last partition is 2026-12-07. Dagster
checks the key against the definition before it creates a run, hence the
error with no run. Adding rows to the CSV does not add partitions; the CSV is
only read inside a run. Polars has nothing to do with it (nothing was read).

## The evidence line

```
dagster._core.errors.DagsterUnknownPartitionError: Could not find a partition with key `2026-12-08`.
```

together with the `end_date="2026-12-08"` line above, from the file they
attached.

## Fix

For a source that keeps delivering, remove `end_date`: a daily definition
without it gains a partition each day once that day is complete (UTC).
Or move `end_date` forward each time, which is easy to forget. Then
`make backfill DAYS=2026-12-08`. `dg check defs` passing proves only that
the code loads, not that a given key exists.

## If the evidence had not been enough

Ask for: the partitions definition (the `DailyPartitionsDefinition(...)`
line), the exact command and its full error, and the last partition key the
UI shows. If the definition had no `end_date`, the next question is the
clock: today's partition appears only after the day has ended.
