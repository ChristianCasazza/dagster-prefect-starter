# Answer: the corrected day was checked but never published

## Diagnosis

The fingerprint did its job. A day is published by the asset
`temperatures_published`, which runs only in the job `temperatures_daily`,
after the key check passed in the same run. The customer launched two
assets by name instead of the job, so the run wrote a new
`temperatures/2026-12-05.parquet` and checked it, but never wrote a new
published record. The record still describes the file from the original
job run (`30852839`), and the file is now different (it holds the corrected
value), so the flow refuses it.

The theory about non-reproducible Parquet is wrong in this case: the file
changed because its content changed. Comparing row counts would have let a
file through that no published record vouches for, which is the thing the
record exists to prevent.

## The evidence line

The re-run has no `temperatures_published` line, and ran as an asset job:

```
SUCCESS  __ASSET_JOB [2026-12-05]  (run cc41194c)
```

while the record still names the earlier run:

```
  "dagster_run_id": "30852839-a049-4a2f-8a94-29adec105258"
```

and the flow says so:

```
starter.shared.NotPublished: temperatures 2026-12-05: /srv/project/data/warehouse/temperatures/2026-12-05.parquet changed after it was published (Dagster run 30852839-a049-4a2f-8a94-29adec105258). The newer file has not passed its check; look at the latest Dagster run for that day.
```

The `ls -l` shows the same thing in time: the Parquet file is newer than the
record.

## Fix

Re-run the day through the job, which writes, checks and publishes
together: `make backfill DAYS=2026-12-05` (or `uv run dg launch --job
temperatures_daily --partition 2026-12-05`). Then run the briefing again.
Nothing needs to be switched off.

## If the evidence had not been enough

Ask for: the exact command of the re-run (job or assets?), its run summary,
the published record for the day (`data/published/temperatures/<day>.json`)
and its `dagster_run_id`, and the latest Dagster run for that day. A record
naming an older run than the latest one is the signature of this mistake.
